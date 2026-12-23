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

/// The cursor's fourth member in a run's entry: an offset is inside a line being skipped (stdout, stderr), and
/// the run's end was given.
pub(super) const CUT_OUT: u64 = 1;

pub(super) const CUT_ERR: u64 = 2;

pub(super) const EXIT_GIVEN: u64 = 4;

/// Held lines of a stream were let go of for their size (stdout, stderr).
pub(super) const SHORT_OUT: u64 = 8;

pub(super) const SHORT_ERR: u64 = 16;

/// Where in the flags the context lines owed on each stream are.
pub(super) const OWED: [u32; 2] = [8, 16];

/// A run a cursor names: `[born, run]`, or `[born, run, stdout, stderr]` with a fifth member of flags when any
/// is set; then its job, and what the entries of this read also carry (its mark and scope, else empty), so that
/// a run that is gone can still be named.
#[derive(Clone, Serialize, De)]
pub(super) struct Named(
    pub(super) Vec<u64>,
    pub(super) String,
    pub(super) String,
    pub(super) String,
);

/// A search adds two numbers after the flags: the offsets below which a line opens no context window.
///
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
        if !matches!(e.0.len(), 2 | 4 | 5 | 7) {
            return None;
        }
        open.insert(e.0[0], e);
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
