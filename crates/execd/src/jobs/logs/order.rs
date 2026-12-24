//! Where an entry sorts, and what a read is between: the keys of the kernel, as the reader holds them.

use execd_jobs::logs::{
    EXITED, Key, STARTED, in_span, merge_lt, reads_before, time_ceil, time_floor,
};

/// The mark before everything.
pub(super) const ZERO: Key = Key {
    time: 0,
    job: 0,
    pos: 0,
    rank: STARTED,
};

pub(super) fn started_key(born: u64) -> Key {
    Key {
        time: born,
        job: born,
        pos: 0,
        rank: STARTED,
    }
}

pub(super) fn exit_key(born: u64, end_ns: u64) -> Key {
    Key {
        time: end_ns,
        job: born,
        pos: u64::MAX,
        rank: EXITED,
    }
}

/// The entries a read is between: past `floor` ([`time_floor`]) and before `ceil`.
#[derive(Clone, Copy)]
pub(super) struct Span {
    pub(super) floor: Key,
    pub(super) ceil: Option<Key>,
}

impl Default for Span {
    fn default() -> Self {
        Self {
            floor: ZERO,
            ceil: None,
        }
    }
}

impl Span {
    pub(super) fn new([since, until]: [u64; 2]) -> Self {
        let floor = if since > 0 { time_floor(since) } else { ZERO };
        let ceil = (until < u64::MAX).then(|| time_ceil(until));
        Self { floor, ceil }
    }

    /// The span ending at a page's end too, when that comes first: what a page's own lines are in.
    pub(super) fn ending(self, page: Option<Key>) -> Self {
        let ceil = match (self.ceil, page) {
            (Some(a), Some(b)) => Some(if merge_lt(&a, &b) { a } else { b }),
            (a, b) => a.or(b),
        };
        Self { ceil, ..self }
    }

    pub(super) fn holds(&self, k: &Key) -> bool {
        in_span(k, &self.floor, self.ceil)
    }
}

/// A key as a heap holds it, with what it is the key of. The order is the kernel's ([`merge_lt`]).
#[derive(Clone, Copy)]
pub(super) struct Ranked<T>(pub(super) Key, pub(super) T);

impl<T> PartialEq for Ranked<T> {
    fn eq(&self, o: &Self) -> bool {
        self.0 == o.0
    }
}

impl<T> Eq for Ranked<T> {}

impl<T> PartialOrd for Ranked<T> {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}

impl<T> Ord for Ranked<T> {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        if merge_lt(&self.0, &o.0) {
            std::cmp::Ordering::Less
        } else if merge_lt(&o.0, &self.0) {
            std::cmp::Ordering::Greater
        } else {
            std::cmp::Ordering::Equal
        }
    }
}

/// A run as the merge queues it: the key and its place among the read's runs. The order is the kernel's
/// ([`reads_before`]), which tells apart runs queued at one key.
#[derive(Clone, Copy)]
pub(super) struct Queued(pub(super) Key, pub(super) usize);

impl PartialEq for Queued {
    fn eq(&self, o: &Self) -> bool {
        self.cmp(o).is_eq()
    }
}

impl Eq for Queued {}

impl PartialOrd for Queued {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}

impl Ord for Queued {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        if reads_before(&self.0, self.1, &o.0, o.1) {
            std::cmp::Ordering::Less
        } else if reads_before(&o.0, o.1, &self.0, self.1) {
            std::cmp::Ordering::Greater
        } else {
            std::cmp::Ordering::Equal
        }
    }
}
