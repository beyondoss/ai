//! `context`: the lines before and after each match, of its own run and stream. The decisions are
//! `execd_jobs::logs` ([`context_step`], [`context_keeps`], [`window_owes`]).

use super::super::*;
use super::lines::Ln;
use execd_jobs::logs::{ContextStep, context_keeps, context_step, window_owes};
use std::collections::VecDeque;

/// The most `context` may ask.
pub(crate) const CONTEXT_MAX: u64 = 50;

/// The context state of one run's two streams.
#[derive(Default)]
pub(super) struct Context {
    /// Lines that may come to precede a match, oldest first, none given. They are read again on a resume.
    pub held: [VecDeque<Ln>; 2],
    pub(super) bytes: [u64; 2],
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
        line.owed = u8::try_from(self.owed[s]).unwrap_or(u8::MAX);
        let (step, owed) = context_step(matched && line.start >= self.quiet[s], self.owed[s], n);
        self.owed[s] = owed;
        match step {
            ContextStep::Open => {
                line.cut = self.cut[s] && (self.held[s].len() as u64) < n;
                for before in self.held[s].drain(..) {
                    if window_owes(by_tail, line.seen, before.seen) {
                        ready.push_back(before);
                    }
                }
                self.bytes[s] = 0;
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
            ContextStep::Hold if n == 0 => {}
            ContextStep::Hold => {
                // Its own copy: a slice would keep the whole chunk it came in.
                line.text = Bytes::copy_from_slice(&line.text);
                self.bytes[s] += line.text.len() as u64;
                self.held[s].push_back(line);
                loop {
                    let newer = self.held[s].len().saturating_sub(1) as u64;
                    if self.held[s].is_empty() || context_keeps(newer, self.bytes[s], n) {
                        break;
                    }
                    if let Some(old) = self.held[s].pop_front() {
                        self.bytes[s] -= old.text.len() as u64;
                        self.cut[s] = newer < n;
                    }
                }
            }
        }
    }

    /// Stream `s` starts again, owing `owed`: what it held is read again, or is gone.
    pub fn restart(&mut self, s: usize, owed: u64) {
        self.held[s].clear();
        self.bytes[s] = 0;
        self.owed[s] = owed;
    }
}
