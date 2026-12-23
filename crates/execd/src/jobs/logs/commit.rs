//! What commits an answer: the cursor and `before` of what was written, and when a search may end on them.

use super::super::*;
use super::cursor::{
    CUT_ERR, CUT_OUT, CursorDoc, EXIT_GIVEN, Named, OWED, PlaceDoc, SHORT_ERR, SHORT_OUT, to_token,
    wire_key,
};
use super::lines::{ERR, OUT};
use super::merge::Reader;
use super::source::Src;
use execd_jobs::logs::{
    AnswerEnd, CURSOR_BYTES, answer_more, cursor_lists, may_omit, page_cuts, search_stops,
    vanished_owes,
};

impl Reader {
    /// Make `before` for a tail's answer, its entries written: a page hands on the runs it was given; a first
    /// answer names those still writing and where its cursor reads them on.
    pub(super) fn mint_place(&mut self) {
        let Some(place) = self.place.take() else {
            return;
        };
        if self.page.is_none() {
            let now = times::now_ns();
            for s in &self.srcs {
                let pos = [OUT, ERR].map(|i| s.pos(&self.want, i));
                let (ended, last) = {
                    let j = locked(&s.cell);
                    (j.k.ended(), j.last_ns)
                };
                let pending = (0..2).any(|i| self.want.stream[i] && pos[i] < s.until);
                if s.fin.is_none() && !ended && page_cuts(pending, last, now) {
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
        to_token(&self.cursor_doc().0)
    }

    /// The cursor's document, and whether a finished run read part of the way did not fit in it (it would be
    /// read from its start again).
    pub(super) fn cursor_doc(&self) -> (CursorDoc, bool) {
        // A run that is gone and not yet told stays named until it is.
        let mut open = self.vanished.clone();
        // Finished runs read part of the way: named only as far as they fit.
        let mut spare = Vec::new();
        for s in &self.srcs {
            let (sealed, timed) = {
                let j = locked(&s.cell);
                if j.removed || s.gone {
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
                // An untold gap is an entry to come with no key yet.
                let sealed = j.k.ended() && s.gap_from.is_none();
                (sealed, !j.times_lost)
            };
            // A run the mark still answers for and nothing was read of has no offsets of its own.
            if s.after.is_some() && s.at == 0 {
                continue;
            }
            let next = s.pending();
            if may_omit(sealed, timed, next, self.mark) {
                if s.gave && next.is_some() {
                    spare.push((s, next));
                }
                continue;
            }
            open.push(self.named(s));
        }
        let mut doc = CursorDoc {
            v: 4,
            q: self.query,
            k: wire_key(self.mark),
            s: self.seen,
            r: self.times,
            o: open,
            p: self.page.map(wire_key),
        };
        let mut dropped = false;
        let size = |v: &[u8]| v.len() as u64;
        let mut used = size(&serde_json::to_vec(&doc).unwrap_or_default());
        for (s, next) in spare {
            // Nothing as small as an entry fits any more.
            if used + 16 > CURSOR_BYTES {
                dropped = true;
                break;
            }
            let at = self.named(s);
            let cost = size(&serde_json::to_vec(&at).unwrap_or_default()) + 1;
            if cursor_lists(true, true, next, self.mark, s.gave, used, cost) {
                used += cost;
                doc.o.push(at);
            } else {
                dropped = true;
            }
        }
        (doc, dropped)
    }

    /// A run as a cursor names it.
    pub(super) fn named(&self, s: &Src) -> Named {
        let mut n = vec![s.born, s.run];
        if s.started {
            n.push(s.pos(&self.want, OUT));
            n.push(s.pos(&self.want, ERR));
            let flags = [
                (s.cut(&self.want, OUT), CUT_OUT),
                (s.cut(&self.want, ERR), CUT_ERR),
                (s.exited, EXIT_GIVEN),
                (
                    s.ctx.cut[OUT] || s.ready[OUT].iter().any(|l| l.cut),
                    SHORT_OUT,
                ),
                (
                    s.ctx.cut[ERR] || s.ready[ERR].iter().any(|l| l.cut),
                    SHORT_ERR,
                ),
            ]
            .iter()
            .fold(0, |f, &(set, bit)| if set { f | bit } else { f });
            let flags = flags | s.owed_at(OUT) << OWED[OUT] | s.owed_at(ERR) << OWED[ERR];
            let quiet = [OUT, ERR].map(|i| s.ctx.quiet[i]);
            let quieted = [OUT, ERR]
                .into_iter()
                .any(|i| quiet[i] > s.pos(&self.want, i));
            if flags != 0 || quieted {
                n.push(flags);
            }
            if quieted {
                n.extend(quiet);
            }
        }
        Named(
            n,
            s.job.clone(),
            s.mark.clone().unwrap_or_default(),
            if self.scope.is_none() {
                s.scope.clone()
            } else {
                String::new()
            },
        )
    }

    /// End a batch: the cursor frame that names what it gave, and whether the answer ends here with more to give.
    pub(super) fn cursor_frame(&mut self, out: &mut Vec<u8>, always: bool, end: AnswerEnd) {
        if !self.dirty && !always {
            return;
        }
        self.dirty = false;
        let c = self.cursor();
        self.frame(out, Some(c), end);
    }

    /// The frame that commits what came before it: the cursor (none for a page back that is whole), and once,
    /// what is older. `more`: the answer ends short of what there is to give.
    pub(super) fn frame(&mut self, out: &mut Vec<u8>, cursor: Option<String>, end: AnswerEnd) {
        let mut f = serde_json::Map::new();
        if let Some(c) = cursor {
            f.insert("cursor".into(), c.into());
            if self.end {
                f.insert("end".into(), true.into());
            }
        }
        if let Some(b) = self.before.take() {
            f.insert("before".into(), b.map_or(Value::Null, Value::from));
        }
        if std::mem::take(&mut self.cut) | answer_more(end) {
            f.insert("more".into(), true.into());
        }
        let _ = serde_json::to_writer(&mut *out, &f);
        out.push(b'\n');
    }

    /// Whether this answer of a search, its budget spent, ends here ([`search_stops`]).
    pub(super) fn may_stop(&self) -> bool {
        let w = &self.want;
        let progressed = self.moved
            || self
                .srcs
                .iter()
                .any(|s| [OUT, ERR].into_iter().any(|i| s.pos(w, i) > s.from[i]));
        let rescanning = self
            .srcs
            .iter()
            .any(|s| s.after.is_some() && s.fin.is_none() && !s.dry && s.at > 0 && !s.fresh);
        search_stops(true, progressed, self.cursor_doc().1, rescanning)
    }
}
