//! `context`: the lines before and after each match, of its own run and stream. The decisions are
//! `execd_jobs::logs` ([`context_step`], [`context_keeps`], [`window_owes`]).

use super::super::*;
use super::lines::Ln;
use execd_jobs::logs::{ContextStep, context_keeps, context_step, window_owes};
use std::collections::VecDeque;

/// The most `context` may ask.
pub(crate) const CONTEXT_MAX: u64 = 50;

/// How many lines before the first one a resume has not judged it reads, so that what is held and owed there is
/// as it was: a match owes `n` lines after it, and `n` are held before the next.
pub(super) fn lines_back(n: u64) -> u64 {
    2 * n
}

/// The context state of one run's two streams.
#[derive(Default)]
pub(super) struct Context {
    /// Lines that may come to precede a match, oldest first, none given. They are read again on a resume.
    pub held: [VecDeque<Ln>; 2],
    pub(super) bytes: [u64; 2],
    /// How many lines `held` has parts of.
    lines: [u64; 2],
    /// The line of the last part taken, what was done with it, and what was owed before it: its other parts go
    /// the same way.
    last: [Option<(u64, ContextStep, u8)>; 2],
    /// A line that was let go of while its parts were still coming.
    gone: [Option<u64>; 2],
    /// The lines still to give after the last match.
    pub owed: [u64; 2],
    /// Held lines were let go of for their size since the last match.
    pub cut: [bool; 2],
    /// A line that begins below this opens no window: a tail counted the matches it gives from here on.
    pub quiet: [u64; 2],
}

impl Context {
    /// The next line of its stream: into `ready` if it is given now, held if it may be, else dropped.
    pub fn take(
        &mut self,
        n: u64,
        mut line: Ln,
        matched: bool,
        by_tail: bool,
        ready: &mut VecDeque<Ln>,
    ) {
        let s = line.stream;
        line.matched = matched && n > 0;
        let step = match self.last[s] {
            Some((of, step, owed)) if of == line.line => {
                line.owed = owed;
                match step {
                    ContextStep::Hold => ContextStep::Hold,
                    ContextStep::Open | ContextStep::Give => ContextStep::Give,
                }
            }
            _ => {
                line.owed = u8::try_from(self.owed[s]).unwrap_or(u8::MAX);
                let opens = matched && line.line >= self.quiet[s];
                let (step, owed) = context_step(opens, self.owed[s], n);
                self.owed[s] = owed;
                self.last[s] = Some((line.line, step, line.owed));
                step
            }
        };
        match step {
            ContextStep::Open => {
                line.cut = self.cut[s] && self.lines[s] < n;
                for before in self.held[s].drain(..) {
                    if window_owes(by_tail, line.seen, before.seen) {
                        ready.push_back(before);
                    }
                }
                (self.bytes[s], self.lines[s]) = (0, 0);
                self.cut[s] = false;
                if window_owes(by_tail, line.seen, line.seen) {
                    ready.push_back(line);
                }
            }
            ContextStep::Give => {
                if window_owes(by_tail, line.seen, line.seen) {
                    ready.push_back(line);
                }
            }
            ContextStep::Hold if n == 0 || self.gone[s] == Some(line.line) => {}
            ContextStep::Hold => {
                // Its own copy: a slice would keep the whole chunk it came in.
                line.text = Bytes::copy_from_slice(&line.text);
                self.bytes[s] += line.text.len() as u64;
                if self.held[s].back().is_none_or(|b| b.line != line.line) {
                    self.lines[s] += 1;
                }
                let newest = line.line;
                self.held[s].push_back(line);
                while let Some(of) = self.held[s].front().map(|l| l.line) {
                    let newer = self.lines[s].saturating_sub(1);
                    if context_keeps(newer, self.bytes[s], n) {
                        break;
                    }
                    // A line goes whole.
                    while self.held[s].front().is_some_and(|l| l.line == of) {
                        let Some(old) = self.held[s].pop_front() else {
                            break;
                        };
                        self.bytes[s] -= old.text.len() as u64;
                    }
                    self.lines[s] -= 1;
                    self.cut[s] = newer < n;
                    if of == newest {
                        self.gone[s] = Some(of);
                    }
                }
            }
        }
    }

    /// Whether the parts still to come of the line at `line` are given.
    pub fn takes(&self, s: usize, line: u64) -> bool {
        self.last[s].is_some_and(|(of, step, _)| of == line && step != ContextStep::Hold)
    }

    /// Stream `s` starts again, owing `owed`: what it held is read again, or is gone.
    pub fn restart(&mut self, s: usize, owed: u64) {
        self.held[s].clear();
        (self.bytes[s], self.lines[s]) = (0, 0);
        (self.last[s], self.gone[s]) = (None, None);
        self.owed[s] = owed;
    }
}
