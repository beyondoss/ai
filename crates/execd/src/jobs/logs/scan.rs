//! The scan backwards: where the newest lines of a read begin.

use super::super::output::{self, Guard, Marks};
use super::super::*;
use super::entry::written_len;
use super::lines::{ERR, OUT, Open, pieces, split_lines, usize_of};
use super::long::{Judged, judge};
use super::merge::Reader;
use super::order::{Ranked, Span, ZERO, exit_key, started_key};
use super::select::Want;
use super::source::Bound;
use super::source::{CHUNK, Src, bounds, line_key, mid_line};
use crate::fault::{self, At, Who};
use execd_jobs::logs::{
    AnswerEnd, GAP, Key, LINE, STARTED, answer_more, given, item_time, mark_advance, merge_lt,
    older_page, page_ceil, page_holds, search_stops, tail_holds, tail_reads, tail_start,
};
use std::cmp::Reverse;
use std::collections::BinaryHeap;

/// How much of a log's end a tail scans first; each further step doubles it.
pub(super) const SCAN: u64 = 8 * 1024;

/// A line a tail might give: its key, its size and where it is. Ordered by key.
#[derive(Clone, Copy)]
pub(super) struct Cand {
    pub(super) key: Key,
    pub(super) len: u64,
    pub(super) src: usize,
    pub(super) stream: usize,
    /// Where the line it is a part of begins.
    pub(super) line: u64,
}

/// The newest lines met so far: at most `n`, and at most [`execd_jobs::logs::TAIL_BYTES`] of text.
pub(super) struct Newest {
    pub(super) n: u64,
    /// Only lines the read is between.
    pub(super) span: Span,
    pub(super) held: BinaryHeap<Reverse<Ranked<Cand>>>,
    pub(super) bytes: u64,
    /// The bytes, not `n`, dropped a line.
    pub(super) cut: bool,
}

impl Newest {
    pub(super) fn new(n: u64, span: Span) -> Self {
        Self {
            n,
            span,
            held: BinaryHeap::new(),
            bytes: 0,
            cut: false,
        }
    }

    pub(super) fn full(&self) -> bool {
        self.cut || self.held.len() as u64 >= self.n
    }

    pub(super) fn oldest(&self) -> Key {
        self.held.peek().map_or(ZERO, |Reverse(r)| r.0)
    }

    pub(super) fn hold(&mut self, c: Cand) {
        // Older than what the bytes already dropped: the tail has no hole.
        if !self.span.holds(&c.key) || (self.cut && merge_lt(&c.key, &self.oldest())) {
            return;
        }
        self.bytes += c.len;
        self.held.push(Reverse(Ranked(c.key, c)));
        while !self.held.is_empty() && !tail_holds(self.held.len() as u64 - 1, self.bytes, self.n) {
            if let Some(Reverse(old)) = self.held.pop() {
                self.bytes -= old.1.len;
                self.cut |= (self.held.len() as u64) < self.n;
            }
        }
    }
}

/// How often a tail looks again at a job that wrote past everything it was about to scan.
const TAIL_RESCANS: u8 = 3;

/// Output a scan found gone with output still held before or after it: a loss, as the forward read tells one.
pub(super) struct Loss {
    /// Where to read each stream from to meet it: its open line's start, else where the loss begins.
    from: [u64; 2],
    /// Where the output goes on.
    to: u64,
    /// The time and offset of the first line after it that the scan met.
    after: Option<(u64, u64)>,
}

/// One step of a tail's scan of a job: the lines of `[lo, c)`.
pub(super) struct Window {
    pub(super) lines: Vec<Cand>,
    /// Every line starting at or after this offset and below `c` is in `lines`; `None`: `lo` is inside a line,
    /// so a longer step is needed.
    pub(super) from: Option<u64>,
    /// When the byte at `from` was read.
    pub(super) at_from: u64,
    /// Each stream's offset after its last whole line; `None` where the step did not reach far enough to say.
    pub(super) tops: [Option<u64>; 2],
    /// The first parts of the lines of this step a search leaves out.
    pub(super) skipped: Vec<Cand>,
    /// The losses the step met. None of the lines before one is dropped for it.
    pub(super) lost: Vec<Loss>,
    /// The scan read to `end`.
    pub(super) ended: bool,
    /// `lo` was the log's first byte: there is nothing older.
    pub(super) bottom: bool,
}

/// A line, or part of one, a tail's scan met: its run, stream, own offset and its line's.
#[derive(Clone, Copy)]
pub(super) struct Found {
    pub(super) index: usize,
    pub(super) stream: usize,
    pub(super) start: u64,
    pub(super) line: u64,
    /// More of its line follows it.
    pub(super) partial: bool,
}

/// Offer a line the scan met below `c` to the tail, when it is one the read is about ([`Src::matches`]).
#[allow(clippy::too_many_arguments)]
pub(super) fn offer(
    newest: &mut Newest,
    src: &Src,
    w: &Want,
    held: &Marks,
    c: u64,
    f: Found,
    text: &[u8],
    judged: Option<bool>,
) {
    let key = line_key(held, src.born, f.start);
    if f.line < c
        && src
            .matches(w, f.stream, f.start, &key, text, judged)
            .is_some()
    {
        newest.hold(Cand {
            key,
            len: written_len(&src.job, &src.scope, text, f.start == f.line, f.partial),
            src: f.index,
            stream: f.stream,
            line: f.line,
        });
    }
}

/// [`offer`] a part of a long line, by the verdict on the whole of it.
#[allow(clippy::too_many_arguments)]
async fn judged_offer(
    newest: &mut Newest,
    src: &Src,
    w: &Want,
    mut out: Guard,
    marks: &Marks,
    c: u64,
    f: Found,
    text: &[u8],
    verdict: &mut [Option<(u64, bool, bool)>; 2],
    unfinished: &mut [Option<u64>; 2],
    skipped: &mut Vec<Cand>,
) -> Result<Guard, String> {
    let s = f.stream;
    if f.line >= c || unfinished[s] == Some(f.line) {
        return Ok(out);
    }
    // With no query every line counts, and there is nothing to read it whole for.
    if w.query.is_some() && verdict[s].is_none_or(|v| v.0 != f.line) {
        let (born, line) = (src.born, f.line);
        let (guard, judged) = judge(out, &src.cell, s, line, born, |time, text| {
            w.keep(&src.job, src.run, s, time, text).is_some()
        })
        .await
        .map_err(|()| src.unread())?;
        out = guard;
        match judged {
            // One not searched is no match: the forward read says what became of it.
            Judged::Line(v, _) => {
                verdict[s] = Some((line, v.matched && !v.too_long, v.too_long));
            }
            Judged::Unfinished { .. } => {
                unfinished[s] = Some(line);
                return Ok(out);
            }
        }
    }
    let of = verdict[s].filter(|v| v.0 == f.line);
    if of.is_some_and(|v| v.2) && f.start == f.line {
        let key = line_key(marks, src.born, f.line);
        if src.span.ending(src.page).holds(&key) && page_holds(f.start, src.cut_at[s]) {
            skipped.push(Cand {
                key,
                len: 0,
                src: f.index,
                stream: s,
                line: f.line,
            });
        }
    }
    offer(newest, src, w, marks, c, f, text, of.map(|v| v.1));
    Ok(out)
}

/// Scan `[lo, c)` of a job's output (and past `c` to the end of a line begun before it) for a tail. `end` is
/// where the job's output ended when the tail began.
#[allow(clippy::too_many_arguments)]
pub(super) async fn window(
    src: &Src,
    w: &Want,
    index: usize,
    n: u64,
    depth: u64,
    c: u64,
    end: u64,
    sealed: bool,
) -> Result<Option<Window>, String> {
    let output = locked(&src.cell).output.clone();
    let (born, span) = (src.born, src.span.ending(src.page));
    let mut newest = Newest::new(n, span);
    let mut open: [Option<Open>; 2] = [None, None];
    let mut skip = [true; 2];
    let mut first = [0u64; 2];
    let mut has = [false; 2];
    let mut tops = [None; 2];
    let (mut lo, mut at, mut bottom, mut begun) = (0, 0, false, false);
    // Whether each stream's next byte, at `at`, starts a line; and where the output is known to be held from.
    let (mut line_next, mut held) = ([false; 2], 0);
    let mut marks = Marks::default();
    // A search judges a long line once; `unfinished` names the one it can give nothing of yet.
    let mut verdict: [Option<(u64, bool, bool)>; 2] = [None; 2];
    let mut skipped = Vec::new();
    let mut unfinished: [Option<u64>; 2] = [None; 2];
    let mut later: Vec<(Found, Bytes)> = Vec::new();
    let mut lost: Vec<Loss> = Vec::new();
    // The first offset this step was given output at, and whether each stream has found where a line starts.
    let (mut read_from, mut synced) = (None, [false; 2]);
    loop {
        if w.searches() {
            fault::point(At::LogsChunk, Who::Execd).await;
        }
        let mut out = output.clone().lock_owned().await;
        src.pin.get_or_init(|| out.pin());
        let base = bounds(&locked(&src.cell)).0.max(held);
        if !begun || at < base {
            // The first chunk, or the output dropped under the scan: begin again at what is held.
            lo = c.saturating_sub(depth).max(base);
            at = lo;
            bottom = lo <= base;
            // Only what is at the base is known to start a line; past it a scan finds a newline first.
            (skip, line_next) = ([true; 2], [false; 2]);
            marks = Marks::default();
            first = [lo; 2];
            has = [false; 2];
            open = [None, None];
            newest = Newest::new(n, span);
            (verdict, unfinished) = ([None; 2], [None; 2]);
            skipped.clear();
            lost.clear();
            (read_from, synced) = (None, [false; 2]);
            begun = true;
        }
        let pending = open.iter().flatten().any(|o| o.line < c);
        if at >= end || (at >= c && !pending) {
            if sealed && at >= end {
                for (s, open) in open.iter_mut().enumerate() {
                    if let Some(o) = open.take() {
                        o.end(&mut |start, line, text, partial| {
                            let found = Found {
                                index,
                                stream: s,
                                start,
                                line,
                                partial,
                            };
                            later.push((found, text));
                        });
                    }
                }
            }
            for (f, text) in later.drain(..) {
                out = judged_offer(
                    &mut newest,
                    src,
                    w,
                    out,
                    &marks,
                    c,
                    f,
                    &text,
                    &mut verdict,
                    &mut unfinished,
                    &mut skipped,
                )
                .await?;
            }
            for (s, top) in tops.iter_mut().enumerate() {
                *top = match &open[s] {
                    // What is not given is read on from its first byte.
                    Some(o) if unfinished[s] == Some(o.line) => Some(o.line),
                    Some(o) => Some(o.start),
                    None if bottom || (has[s] && !skip[s]) => Some(end),
                    None if !has[s] && line_next[s] => Some(end),
                    // Its line was lost: no line of it that was given goes past.
                    None if !lost.is_empty() => Some(end),
                    None => None,
                };
            }
            let inside = (0..2).any(|s| w.stream[s] && has[s] && !synced[s]);
            let from = if bottom {
                Some(lo)
            } else if inside {
                None
            } else {
                Some(
                    (0..2)
                        .filter(|&s| has[s])
                        .map(|s| first[s])
                        .max()
                        .unwrap_or(lo)
                        .min(c),
                )
            };
            drop(out);
            let at_from = from.map_or(0, |f| line_key(&marks, born, f).time);
            return Ok(Some(Window {
                lines: newest
                    .held
                    .into_iter()
                    .map(|Reverse(r)| r.1)
                    .filter(|l| from.is_some_and(|f| l.line >= f))
                    .collect(),
                skipped: skipped
                    .into_iter()
                    .filter(|l| from.is_some_and(|f| l.line >= f))
                    .collect(),
                from,
                at_from,
                tops,
                lost,
                ended: at >= end,
                bottom,
            }));
        }
        let max = usize_of(end - at).min(CHUNK);
        let (guard, window) = src.read_on(out, at, max, end).await?;
        out = guard;
        // Nothing to go on. Of a job still writing, where its output goes on is not published yet.
        if window.data.is_empty() && (window.from <= at || !sealed) {
            return Ok(None);
        }
        // Output is gone from here to `window.from`: a loss, or the log let go of its oldest under the scan.
        if window.from > at {
            // Let go: what this step was given is gone too.
            let mut evicted = false;
            if let Some(first) = read_from {
                let (guard, probe) = src.read(out, first, 1).await?;
                out = guard;
                evicted = probe.from > first;
            }
            if evicted {
                // All that was to be scanned is gone: the run is read from its start.
                if window.from >= c {
                    return Ok(None);
                }
                // Begin again at what is held, which is further on each time.
                (held, begun) = (window.from, false);
                continue;
            }
            // Where it began is not in this step: a longer one finds it.
            if read_from.is_none() && at == lo && lo > base {
                return Ok(Some(Window {
                    lines: Vec::new(),
                    skipped: Vec::new(),
                    lost: Vec::new(),
                    from: None,
                    at_from: 0,
                    tops: [None; 2],
                    ended: false,
                    bottom: false,
                }));
            }
            if !sealed && read_from.is_none() && window.from >= c {
                return Ok(None);
            }
            // The forward read's rule ([`Src::evict`]): a line open across it is dropped, and what comes
            // after is read from where a line begins.
            lost.push(Loss {
                from: [OUT, ERR].map(|s| open[s].as_ref().map_or(at, |o| o.start)),
                to: window.from,
                after: None,
            });
            open = [None, None];
            unfinished = [None; 2];
            line_next = window.starts;
            skip = window.starts.map(|starts| !starts);
            synced = [true; 2];
            at = window.from;
            if window.data.is_empty() {
                continue;
            }
        }
        read_from.get_or_insert(window.from);
        if at == lo {
            line_next = window.starts;
            if bottom {
                skip = window.starts.map(|s| !s);
                synced = window.starts;
            }
        }
        let next = window.from + window.data.len() as u64;
        let opened = open.iter().flatten().flat_map(|o| [o.start, o.line]);
        let keep: Vec<u64> = opened.chain(first).chain([lo]).collect();
        marks.take(keep, window.marks);
        pieces(
            window.from,
            window.data,
            &window.stderr,
            |s, mut a, mut piece| {
                line_next[s] = piece.ends_with(b"\n");
                if !w.stream[s] {
                    return;
                }
                has[s] |= a < c;
                if skip[s] {
                    let Some(i) = memchr::memchr(b'\n', &piece) else {
                        return;
                    };
                    skip[s] = false;
                    piece = piece.slice(i + 1..);
                    a += i as u64 + 1;
                    if !synced[s] {
                        (synced[s], first[s]) = (true, a);
                    }
                }
                if !piece.is_empty() {
                    for loss in lost.iter_mut().filter(|l| l.after.is_none() && l.to <= a) {
                        loss.after = Some((line_key(&marks, born, a).time, a));
                    }
                }
                split_lines(&mut open[s], a, piece, &mut |start, line, text, partial| {
                    let found = Found {
                        index,
                        stream: s,
                        start,
                        line,
                        partial,
                    };
                    if w.query.is_some() && (partial || start != line) {
                        later.push((found, text));
                    } else {
                        offer(&mut newest, src, w, &marks, c, found, &text, None);
                    }
                });
            },
        );
        for (f, text) in later.drain(..) {
            out = judged_offer(
                &mut newest,
                src,
                w,
                out,
                &marks,
                c,
                f,
                &text,
                &mut verdict,
                &mut unfinished,
                &mut skipped,
            )
            .await?;
        }
        at = next;
        drop(out);
        // The scan never holds the runtime's thread for more than a chunk.
        tokio::task::yield_now().await;
    }
}

/// Whether a tail's scan has read any run below its end: its answer then differs from asking nothing.
pub(super) fn scanned_any(at: &[(u64, u64, [Option<u64>; 2])], ends: &[(u64, bool)]) -> bool {
    at.iter().zip(ends).any(|(a, e)| a.0 < e.0)
}

/// Where to read stream `s` from so that the `n` lines before the one at `anchor`, which begins at `of`, are
/// held when it gets there: where a line begins.
pub(super) async fn step_back(
    src: &Src,
    index: usize,
    s: usize,
    (anchor, of): (u64, u64),
    n: u64,
    end: u64,
    sealed: bool,
) -> Result<u64, String> {
    let all = Want {
        names: Vec::new(),
        run: None,
        stream: [s == OUT, s == ERR],
        query: None,
        context: 0,
        counted: false,
    };
    let (mut c, mut depth, mut start, mut found) = (anchor, SCAN, of, 0);
    while found < n && c > 0 {
        let Some(win) = window(src, &all, index, n - found, depth, c, end, sealed).await? else {
            break;
        };
        depth = depth.saturating_mul(2);
        let Some(from) = win.from else { continue };
        let mut lines: Vec<u64> = win.lines.iter().map(|l| l.line).collect();
        lines.sort_unstable();
        lines.dedup();
        // Context does not reach across a loss.
        let past = win.lost.iter().map(|l| l.to).filter(|&to| to <= of).max();
        lines.retain(|&line| line < of && past.is_none_or(|to| line >= to));
        found += lines.len() as u64;
        start = start.min(lines.first().copied().unwrap_or(start));
        c = from.min(c);
        if win.bottom || past.is_some() {
            break;
        }
    }
    Ok(start)
}

impl Reader {
    /// Find where the newest `n` lines begin, and set every job to read on from there. Nothing is written here.
    pub(super) async fn find_tail(&mut self, n: u64) {
        // Each job's end as it is now: a job that keeps writing cannot keep a tail reading.
        let mut ends = Vec::with_capacity(self.srcs.len());
        let span = self.span.ending(self.page);
        let mut unread: BinaryHeap<Ranked<usize>> = BinaryHeap::new();
        // Per job: how far down it was scanned, the next step's depth, and each stream's last whole line.
        let mut at: Vec<(u64, u64, [Option<u64>; 2])> = Vec::with_capacity(self.srcs.len());
        for (i, src) in self.srcs.iter_mut().enumerate() {
            let (base, end, sealed, unseen, last_ns, newest_ns, output) = {
                let mut j = locked(&src.cell);
                let output = j.output.clone();
                src.over = j.k.ended();
                j.stamp_end();
                (
                    bounds(&j).0,
                    bounds(&j).1,
                    src.over,
                    j.unseen,
                    j.last_ns,
                    // A loss at its end is told at the end, after its last line.
                    if j.end_lost { j.end_ns } else { j.last_ns },
                    output,
                )
            };
            (src.until, src.last_ns) = (end, last_ns);
            ends.push((end, sealed));
            let mut bound = Key {
                // A log not looked at since a look failed says nothing of how new its last line is: it is read
                // first, and says what it holds or why it cannot.
                time: if sealed && !unseen {
                    item_time(newest_ns, src.born)
                } else {
                    u64::MAX
                },
                job: src.born,
                pos: end,
                rank: LINE,
            };
            let mut top = end;
            if let Some(ceil) = span.ceil {
                if merge_lt(&ceil, &bound) {
                    bound = ceil;
                }
                // No line at or past the end's time is in: the scan begins where those do.
                let upto = output::Upto { end, ended: sealed };
                let out = output.clone().lock_owned().await;
                let past = output::since(out, upto, ceil.time.saturating_add(1)).await;
                // Refused: the scan begins at the end, and says the error there.
                top = match past {
                    Some((_, Ok(past))) => past.clamp(base, end),
                    _ => end,
                };
            }
            at.push((top, SCAN, [None; 2]));
            if (end > base || !sealed) && !given(&bound, &self.span.floor) {
                unread.push(Ranked(bound, i));
            }
        }
        // One more than asked, to know whether there is an older one.
        let want_lines = n.saturating_add(1);
        let mut newest = Newest::new(want_lines, span);
        // The runs whose bytes went away under the scan.
        let mut unscanned = vec![false; self.srcs.len()];
        // How often a run was looked at again for that, and whether one still had nothing to show.
        let mut again = vec![0; self.srcs.len()];
        let mut outrun = false;
        // The runs whose scan reached the log's first byte.
        let mut bottomed = vec![false; self.srcs.len()];
        let mut tops_at: Vec<u64> = at.iter().map(|a| a.0).collect();
        // What the steps met that a search leaves out.
        let mut skipped: Vec<Cand> = Vec::new();
        // The losses they met, each with its run and the key its gap is told at.
        let mut lost: Vec<(usize, [u64; 2], Key)> = Vec::new();
        // Where a search out of time stopped: every line at or after it was read, none before it.
        let mut stopped = None;
        while let Some(Ranked(bound, i)) = unread.pop() {
            if !tail_reads(newest.full(), newest.oldest(), bound) {
                break;
            }
            let (end, sealed) = ends[i];
            let (c, depth, tops) = at[i];
            let scanned = window(
                &self.srcs[i],
                &self.want,
                i,
                want_lines,
                depth,
                c,
                end,
                sealed,
            )
            .await;
            let win = match scanned {
                Ok(Some(win)) => win,
                Ok(None) => {
                    // All that was to be scanned is gone: the job wrote past it. Its newest lines are further on,
                    // and an empty tail would read as no output. A range that ends is not moved.
                    let newest_step = c == tops_at[i] && span.ceil.is_none() && !sealed;
                    if newest_step && again[i] < TAIL_RESCANS {
                        again[i] += 1;
                        let cell = self.srcs[i].cell.clone();
                        output::relook(&self.ctx, &cell).await;
                        let (now, ended) = {
                            let j = locked(&cell);
                            (bounds(&j).1, j.k.ended())
                        };
                        if now > end {
                            self.srcs[i].until = now;
                            ends[i] = (now, ended);
                            (tops_at[i], at[i]) = (now, (now, SCAN, [None; 2]));
                            unread.push(Ranked(bound, i));
                            continue;
                        }
                    }
                    // Outrun every time: the answer says there is more, and its cursor reads on to it.
                    outrun |= newest_step;
                    unscanned[i] = true;
                    continue;
                }
                Err(why) => {
                    self.failed = Some(why);
                    return;
                }
            };
            let first_step = c == tops_at[i];
            let tops = [OUT, ERR].map(|s| {
                let seen = (first_step && (c == end || win.ended))
                    .then_some(win.tops[s])
                    .flatten();
                tops[s].or(seen)
            });
            let resolved = c < end || (0..2).all(|s| !self.want.stream[s] || win.tops[s].is_some());
            // Until each stream's last whole line is found the step is made again, longer, from the end.
            let (next, bound) = match win.from {
                Some(from) if resolved => {
                    for line in win.lines {
                        newest.hold(line);
                    }
                    skipped.extend(win.skipped);
                    for loss in win.lost {
                        // With no line met after it: the one the last step began at, or the run's end.
                        let (time, pos) = loss.after.unwrap_or_else(|| {
                            if c < end {
                                (bound.time, c)
                            } else if sealed {
                                (locked(&self.srcs[i].cell).end_ns, end)
                            } else {
                                (u64::MAX, end)
                            }
                        });
                        let key = Key {
                            time,
                            job: self.srcs[i].born,
                            pos,
                            rank: GAP,
                        };
                        lost.push((i, loss.from, key));
                    }
                    bottomed[i] = win.bottom;
                    (
                        from,
                        Key {
                            time: win.at_from,
                            // The run's own, not the bound's, which may be the end of the range.
                            job: self.srcs[i].born,
                            pos: from,
                            rank: STARTED,
                        },
                    )
                }
                _ => (c, bound),
            };
            at[i] = (next, depth.saturating_mul(2), tops);
            // What is left of a run below a line before the range is all before it.
            if !(win.bottom && resolved || given(&bound, &self.span.floor)) {
                unread.push(Ranked(bound, i));
            }
            // A run whose end is not known sorts last until it has been scanned once. A page stops only below
            // where it began, so the next one is shorter.
            if let Some(&Ranked(b, _)) = unread.peek()
                && let spent = self.spent()
                && spent
                && b.time != u64::MAX
                && tail_reads(newest.full(), newest.oldest(), b)
                && search_stops(
                    spent,
                    match self.page {
                        Some(p) => merge_lt(&page_ceil(Key { rank: LINE, ..b }), &p),
                        None => scanned_any(&at, &ends),
                    },
                )
            {
                stopped = Some(b);
                break;
            }
        }
        if let Some(f) = stopped {
            while newest.held.peek().is_some_and(|r| merge_lt(&r.0.0, &f)) {
                newest.held.pop();
            }
        }
        let older = stopped.is_some() || older_page(newest.held.len() as u64, n, newest.cut);
        self.more = newest.cut || outrun || (stopped.is_some() && answer_more(AnswerEnd::Budget));
        while newest.held.len() as u64 > n {
            newest.held.pop();
        }
        if !older {
            // The span holds no more than that: the tail is everything in it.
            self.queue();
            return;
        }
        // A search out of time reads on from where it stopped, as if a line began there.
        let oldest = match stopped {
            Some(f) if !newest.cut => Key { rank: LINE, ..f },
            _ => newest.oldest(),
        };
        let mark = tail_start(oldest);
        self.mark = mark;
        self.place = self.before.is_some().then(|| page_ceil(oldest));
        // The oldest part each stream gives, and where its line begins.
        let mut first: Vec<[Option<(u64, u64)>; 2]> = vec![[None; 2]; self.srcs.len()];
        for Reverse(Ranked(_, c)) in &newest.held {
            let p = &mut first[c.src][c.stream];
            let part = (c.key.pos, c.line);
            *p = Some(p.map_or(part, |p| p.min(part)));
        }
        // A line left out that is newer than the oldest match is read too, and so counted here: what is older is
        // the page before's.
        for c in skipped.iter().filter(|c| !merge_lt(&c.key, &oldest)) {
            let p = &mut first[c.src][c.stream];
            let part = (c.line, c.line);
            *p = Some(p.map_or(part, |p| p.min(part)));
        }
        for (i, src) in self.srcs.iter_mut().enumerate() {
            let (end, sealed) = ends[i];
            src.seek = None;
            src.below = [OUT, ERR].map(|s| first[i][s].map(|f| f.0).or(at[i].2[s]).unwrap_or(end));
            src.resumed = [OUT, ERR].map(|s| first[i][s].and_then(|(at, line)| mid_line(at, line)));
            let n = self.want.context;
            for s in [OUT, ERR] {
                // The lines before the oldest match, and before whatever a running job writes next.
                if n > 0 && self.want.stream[s] && (first[i][s].is_some() || !sealed) {
                    let anchor = first[i][s].unwrap_or((src.below[s], src.below[s]));
                    src.ctx.quiet[s] = anchor.1;
                    match step_back(src, i, s, anchor, n, end, sealed).await {
                        Ok(at) => src.below[s] = at,
                        Err(why) => {
                            self.failed = Some(why);
                            return;
                        }
                    }
                    src.resumed[s] = None;
                }
            }
            // A loss whose gap is on this page is read from where it began, so the forward read meets it.
            for (_, from, _) in lost
                .iter()
                .filter(|(run, _, key)| *run == i && !given(key, &mark) && span.holds(key))
            {
                for s in [OUT, ERR] {
                    if self.want.stream[s] && from[s] < src.below[s] {
                        (src.below[s], src.resumed[s]) = (from[s], None);
                    }
                }
            }
            src.at = (0..2)
                .filter(|&s| self.want.stream[s])
                .map(|s| src.below[s])
                .min()
                .unwrap_or(end);
            src.started = given(&started_key(src.born), &mark);
            src.gave = src.started;
            // Its end's stamp is set once, and its oldest byte only says where a gap begins.
            let (end_ns, base) = {
                let mut j = locked(&src.cell);
                j.stamp_end();
                (j.end_ns, bounds(&j).0)
            };
            src.exited = sealed && given(&exit_key(src.born, end_ns), &mark);
            src.bound = Bound::From(mark_advance(
                started_key(src.born),
                Key {
                    rank: mark.rank.saturating_add(1),
                    ..mark
                },
            ));
            // Left out of the cursor as given.
            src.gone |= src.exited;
            // A run whose log dropped bytes, and whose oldest held is in reach of the page, is read from the
            // start: its gap comes where its first line does, and the mark says what of it is not asked for. So
            // is one whose bytes went away under the scan.
            if unscanned[i] || (base > 0 && (bottomed[i] || base == end)) {
                (src.below, src.at, src.after, src.gone) = ([0; 2], 0, Some(mark), false);
                src.by_tail = true;
            }
        }
        self.queue();
    }
}
