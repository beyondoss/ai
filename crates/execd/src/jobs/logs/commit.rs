//! What commits an answer: the cursor and `before` of what was written, and when a search may end on them.

use super::super::*;
use super::answer::{Answer, Commit};
use super::cursor::{CursorDoc, Left, Named, PlaceDoc, to_token, wire_key};
use super::lines::{ERR, OUT};
use super::merge::Reader;
use super::order::Ranked;
use super::source::Src;
use execd_jobs::logs::{
    AnswerEnd, CURSOR_BYTES, Key, answer_more, cursor_lists, judged_mark, may_omit, page_cuts,
    reread_paid, search_stops, vanished_owes,
};

impl Reader {
    /// Make `before` for a tail's answer, its entries written: a page hands on the runs it was given; a first
    /// answer names those still writing and where its cursor reads them on.
    pub(super) fn mint_place(&mut self) {
        let Some(place) = self.place.take() else {
            return;
        };
        if self.page.is_none() {
            let now = stamp::now_ns();
            for s in &self.srcs {
                let pos = [OUT, ERR].map(|i| s.pos(&self.want, i));
                let pending = (0..2).any(|i| self.want.stream[i] && pos[i] < s.until);
                if s.fin.is_none() && !s.over && page_cuts(pending, s.last_ns, now) {
                    self.cuts.push([s.born, pos[OUT], pos[ERR]]);
                }
            }
        }
        self.before = Some(Some(to_token(&PlaceDoc {
            v: 4,
            q: self.query,
            r: self.times,
            b: wire_key(place),
            o: self.cuts.clone(),
        })));
    }

    /// The cursor after what was written: the mark, and the runs that differ from it.
    pub(super) fn cursor(&self) -> String {
        to_token(&self.cursor_doc())
    }

    /// The cursor's mark: that of the entries given, and in a search, past what it rejected too ([`judged_mark`]).
    pub(super) fn cursor_mark(&self) -> Key {
        if self.want.query.is_none() {
            return self.mark;
        }
        let frontier = self
            .srcs
            .iter()
            .filter(|s| !s.gone)
            .filter_map(Src::to_give)
            .min_by_key(|&k| Ranked(k, ()));
        judged_mark(self.mark, frontier)
    }

    /// The cursor's document.
    pub(super) fn cursor_doc(&self) -> CursorDoc {
        let mark = self.cursor_mark();
        // A run that is gone and not yet told stays named until it is.
        let mut open = self.vanished.clone();
        // Finished runs read part of the way: named only as far as they fit. One left out is read on by the mark.
        let mut spare = Vec::new();
        for s in &self.srcs {
            // The one look at the job made here, and it can only name a run, never leave one out: removed since it
            // was read, with its end not given.
            if s.gone || locked(&s.cell).removed {
                let owed = if s.gone {
                    s.owes
                } else {
                    vanished_owes(s.exited)
                };
                if owed {
                    open.push(self.named(s));
                }
                continue;
            }
            // A run the mark still answers for and nothing was read of has no offsets of its own; unless it was
            // found with no more for now, and may write behind the mark.
            if s.after.is_some() && s.at == 0 && (!s.dry || s.fin.is_some()) {
                continue;
            }
            let next = s.to_give();
            if may_omit(s.sealed(next), next, mark) {
                // A run resumed by the mark gets no offsets for that: the mark is where it is read on from.
                if s.after.is_none() && s.gave && next.is_some() {
                    spare.push((s, next));
                }
                continue;
            }
            open.push(self.named(s));
        }
        let mut doc = CursorDoc {
            v: 4,
            q: self.query,
            k: wire_key(mark),
            s: self.seen,
            r: self.times,
            o: open,
            p: self.page.map(wire_key),
        };
        let size = |v: &[u8]| v.len() as u64;
        let mut used = size(&serde_json::to_vec(&doc).unwrap_or_default());
        for (s, next) in spare {
            // Nothing as small as an entry fits any more.
            if used + 16 > CURSOR_BYTES {
                break;
            }
            let at = self.named(s);
            let cost = size(&serde_json::to_vec(&at).unwrap_or_default()) + 1;
            if cursor_lists(true, next, mark, s.gave, used, cost) {
                used += cost;
                doc.o.push(at);
            }
        }
        doc
    }

    /// A run as a cursor names it.
    pub(super) fn named(&self, s: &Src) -> Named {
        let left = s.started.then(|| Left {
            at: [OUT, ERR].map(|i| s.pos(&self.want, i)),
            skip: [OUT, ERR].map(|i| s.in_fragment(&self.want, i)),
            exited: s.exited,
            short: [OUT, ERR].map(|i| s.ctx.cut[i] || s.ready[i].iter().any(|l| l.cut)),
            owed: [OUT, ERR].map(|i| s.owed_at(i)),
            line: [OUT, ERR].map(|i| s.line_of(&self.want, i)),
            quiet: s.ctx.quiet,
        });
        let scope = if self.scope.is_none() {
            s.scope.clone()
        } else {
            String::new()
        };
        let mark = s.mark.clone().unwrap_or_default();
        Named::new(s.born, s.run, left, s.job.clone(), mark, scope)
    }

    /// End a batch: the cursor frame that names what it gave, and whether the answer ends here with more to give.
    pub(super) fn cursor_frame<A: Answer>(&mut self, out: &mut A, always: bool, end: AnswerEnd) {
        if !self.dirty && !always {
            return;
        }
        self.dirty = false;
        let c = self.cursor();
        self.frame(out, Some(c), end);
    }

    /// The frame that commits what came before it: the cursor (none for a page back that is whole), and once,
    /// what is older. `more`: the answer ends short of what there is to give.
    pub(super) fn frame<A: Answer>(&mut self, out: &mut A, cursor: Option<String>, end: AnswerEnd) {
        out.commit(Commit {
            before: self.before.take(),
            end: cursor.is_some() && self.range_over,
            cursor,
            more: std::mem::take(&mut self.more) | answer_more(end),
            skipped_long_lines: std::mem::take(&mut self.skipped),
        });
    }

    /// Whether this answer of a search, its budget spent, ends here ([`search_stops`]).
    pub(super) fn may_stop(&self) -> bool {
        if !self.spent() {
            return false;
        }
        // A run resumed by the mark is read before anything after it: one not read yet is still to be got back to.
        let caught_up = !self.srcs.iter().any(|s| s.started && s.back_by_mark());
        let capped = self.since.elapsed() >= self.cap;
        if !reread_paid(self.again, self.read, caught_up, capped) {
            return false;
        }
        let doc = self.cursor_doc();
        // A run the cursor leaves out has got nowhere, however far it was read: only what it keeps counts.
        let further = doc.o.iter().any(|at| {
            self.srcs.iter().any(|s| {
                s.born == at.born()
                    && [OUT, ERR]
                        .into_iter()
                        .any(|i| s.pos(&self.want, i) > s.from[i])
            })
        });
        search_stops(true, doc.k > wire_key(self.asked) || further)
    }
}
