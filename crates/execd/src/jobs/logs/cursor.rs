//! The text of `cursor` and `before`: what they hold, and how they are written and read.

use super::select::Want;
use execd_jobs::logs::Key;
use serde::{Deserialize as De, Serialize};
use std::collections::HashMap;

/// What a cursor belongs to: a hash of its query's filters (not of how much it asks for). A new filter joins
/// here. FNV-1a over their canonical JSON: it must answer the same after a restart, and is no secret.
pub(super) fn query_hash(scope: Option<&str>, w: &Want) -> u64 {
    let mut names = w.names.clone();
    names.sort_unstable();
    names.dedup();
    let query = w.query.as_ref().map(|q| q.0.as_str());
    let raw =
        serde_json::to_vec(&(scope, names, w.run, w.stream, query, w.context)).unwrap_or_default();
    raw.iter().fold(0xcbf2_9ce4_8422_2325, |h, &b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    })
}

/// The flags of a run's entry: an offset is inside a line being skipped (stdout, stderr), and the run's end
/// was given.
const CUT_OUT: u64 = 1;
const CUT_ERR: u64 = 2;
const EXIT_GIVEN: u64 = 4;
/// Held lines of a stream were let go of for their size (stdout, stderr).
const SHORT_OUT: u64 = 8;
const SHORT_ERR: u64 = 16;
/// Some of a skipped line's rest was met (stdout, stderr).
const SEEN_OUT: u64 = 32;
const SEEN_ERR: u64 = 64;
/// Where in the flags the context lines owed on each stream are: shifts, not flag values, so the counts sit in
/// bits 8-15 and 16-23, above the flags.
const OWED: [u32; 2] = [8, 16];

/// Where a cursor leaves a run that something was read of, per stream (stdout, stderr).
#[derive(Clone, Copy)]
pub(super) struct Left {
    /// The offset of the first line, or part of one, not given.
    pub(super) at: [u64; 2],
    /// Where the line `at` is in begins.
    pub(super) line: [u64; 2],
    /// `at` is inside a line being skipped, whose gap was told.
    pub(super) skip: [bool; 2],
    /// Some of that line's rest was met.
    pub(super) seen: [bool; 2],
    pub(super) exited: bool,
    /// Context lines were let go of for their size.
    pub(super) short: [bool; 2],
    /// Context lines still owed after a match.
    pub(super) owed: [u64; 2],
    /// The offset below which a line opens no context window.
    pub(super) quiet: [u64; 2],
}

/// A run a cursor names: `[born, run]`, or `[born, run, stdout, stderr]`, with flags as a fifth member when any
/// is set, then the two `quiet` offsets when they are past `at`, then the two `line` offsets when an `at` is
/// inside a long line; then its job, and what the entries of this
/// read also carry (its mark and scope, else empty), so that a run that is gone can still be named.
#[derive(Clone, Serialize, De)]
pub(super) struct Named(Vec<u64>, String, String, String);

impl Named {
    pub(super) fn new(
        born: u64,
        run: u64,
        left: Option<Left>,
        job: String,
        mark: String,
        scope: String,
    ) -> Self {
        let mut n = vec![born, run];
        if let Some(l) = left {
            n.extend(l.at);
            let flags = [
                (l.skip[0], CUT_OUT),
                (l.skip[1], CUT_ERR),
                (l.seen[0], SEEN_OUT),
                (l.seen[1], SEEN_ERR),
                (l.exited, EXIT_GIVEN),
                (l.short[0], SHORT_OUT),
                (l.short[1], SHORT_ERR),
            ]
            .iter()
            .fold(0, |f, &(set, bit)| if set { f | bit } else { f });
            let flags = flags | l.owed[0] << OWED[0] | l.owed[1] << OWED[1];
            let quieted = l.quiet[0] > l.at[0] || l.quiet[1] > l.at[1];
            let inside = l.line != l.at;
            if flags != 0 || quieted || inside {
                n.push(flags);
            }
            if quieted || inside {
                n.extend(l.quiet);
            }
            if inside {
                n.extend(l.line);
            }
        }
        Self(n, job, mark, scope)
    }

    /// The stamp the run was born with: what it is known by.
    pub(super) fn born(&self) -> u64 {
        self.0[0]
    }

    pub(super) fn run(&self) -> u64 {
        self.0[1]
    }

    pub(super) fn job(&self) -> &str {
        &self.1
    }

    pub(super) fn mark(&self) -> Option<&str> {
        (!self.2.is_empty()).then_some(&self.2)
    }

    pub(super) fn scope(&self) -> Option<&str> {
        (!self.3.is_empty()).then_some(&self.3)
    }

    /// Where it was left; `None` when nothing of it was read.
    pub(super) fn left(&self) -> Option<Left> {
        let n = &self.0;
        let at = [*n.get(2)?, *n.get(3)?];
        let flags = n.get(4).copied().unwrap_or(0);
        Some(Left {
            at,
            line: match (n.get(7), n.get(8)) {
                (Some(&out), Some(&err)) => [out, err],
                _ => at,
            },
            skip: [CUT_OUT, CUT_ERR].map(|bit| flags & bit != 0),
            seen: [SEEN_OUT, SEEN_ERR].map(|bit| flags & bit != 0),
            exited: flags & EXIT_GIVEN != 0,
            short: [SHORT_OUT, SHORT_ERR].map(|bit| flags & bit != 0),
            owed: OWED.map(|shift| flags >> shift & 0xff),
            quiet: [5, 6].map(|i| n.get(i).copied().unwrap_or(0)),
        })
    }
}

/// The cursor on the wire: its query ([`query_hash`]), the mark, the greatest stamp seen, the range as resolved
/// (`[since, until]`, 0 and `u64::MAX` for none), the runs that differ from the mark, and for a page back that
/// was cut short, where the page ends.
#[derive(Serialize, De)]
pub(super) struct CursorDoc {
    pub(super) v: u8,
    pub(super) q: u64,
    pub(super) k: [u64; 4],
    pub(super) s: u64,
    pub(super) r: [u64; 2],
    pub(super) o: Vec<Named>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) p: Option<[u64; 4]>,
}

/// A `before` on the wire: its query, the range as resolved, the key its page ends at, and `[born, stdout,
/// stderr]` of each run that was still writing at the first answer ([`page_cuts`]).
#[derive(Serialize, De)]
pub(super) struct PlaceDoc {
    pub(super) v: u8,
    pub(super) q: u64,
    pub(super) r: [u64; 2],
    pub(super) b: [u64; 4],
    pub(super) o: Vec<[u64; 3]>,
}

pub(super) fn wire_key(k: Key) -> [u64; 4] {
    [k.time, k.job, k.pos, u64::from(k.rank)]
}

pub(super) fn read_key([time, job, pos, rank]: [u64; 4]) -> Option<Key> {
    Some(Key {
        time,
        job,
        pos,
        rank: u8::try_from(rank).ok()?,
    })
}

pub(super) fn to_token(doc: &impl Serialize) -> String {
    use base64::Engine as _;
    let raw = serde_json::to_vec(doc).unwrap_or_default();
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw)
}

pub(super) fn from_token<T: serde::de::DeserializeOwned>(text: &str) -> Option<T> {
    use base64::Engine as _;
    let raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(text)
        .ok()?;
    serde_json::from_slice(&raw).ok()
}

/// A cursor read back.
#[derive(Default)]
pub(super) struct Given {
    pub(super) query: u64,
    pub(super) mark: Option<Key>,
    pub(super) seen: u64,
    pub(super) range: [u64; 2],
    pub(super) open: HashMap<u64, Named>,
    pub(super) page: Option<Key>,
}

pub(super) fn decode_cursor(text: &str) -> Option<Given> {
    let doc: CursorDoc = from_token(text)?;
    let mut open = HashMap::new();
    for e in doc.o {
        if !matches!(e.0.len(), 2 | 4 | 5 | 7 | 9) {
            return None;
        }
        open.insert(e.born(), e);
    }
    (doc.v == 4).then_some(Given {
        query: doc.q,
        mark: Some(read_key(doc.k)?),
        seen: doc.s,
        range: doc.r,
        open,
        page: match doc.p {
            Some(k) => Some(read_key(k)?),
            None => None,
        },
    })
}

pub(super) fn decode_place(text: &str) -> Option<(PlaceDoc, Key)> {
    let doc: PlaceDoc = from_token(text)?;
    let key = read_key(doc.b)?;
    (doc.v == 4).then_some((doc, key))
}
