//! A job's output as execd holds it: the spool, whose `log/` the keeper writes and execd only reads.
//!
//! **Reading.** Every read lists the log afresh ([`crate::log::read`]); it needs no lock against the writer. It
//! is told where the job's published output ends ([`Upto`]) and never answers past it, so a client's offset
//! is never one a later read calls ahead of the job. Every read is disk, so every read is off the runtime.
//!
//! **Publishing.** A running job's `out_base`, `out_end` and `last_ns` are published by its [`Follower`], woken
//! by a watch on `log/`. It keeps the reader's place, so a wake costs the new records and nothing else. While a
//! reader waits for the job ([`watched`]) every write wakes it; while none does it looks once in a [`rest`] and
//! hears no write in between, and a reader that asks looks for itself ([`fresh`]). Its end is published once, by
//! [`finish`], with what was lost.
//!
//! **A failure to look is never an empty log.** A read refused is an error that keeps the position; a follower
//! keeps looking; nothing is deleted for it.
//!
//! **Lock order: `map` then `cell`, and `output` then `cell`; a cell's lock is a leaf.** Nothing that holds a
//! cell (or the map) takes an output's lock, and no I/O happens under a cell's lock: the runtime thread takes
//! every cell's lock ([`super::Jobs::alive`], `list`), so a disk that stops answering under one would stop the
//! server. The output's lock only orders a deletion against the reads and the syncs in flight.
//!
//! **A removal and an ended job's `fsync`** (`jobs::sync_output`). The sync holds [`Output::files`], not the
//! output, so reads go on; a deletion lets go of the output, then takes the files before it unlinks.
//! Order: output, then files.

use std::os::fd::OwnedFd;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::BytesMut;

use nix::sys::inotify::WatchDescriptor;
use tokio::sync::{Mutex, MutexGuard, OwnedMutexGuard};
use tokio_util::sync::CancellationToken;

use super::{Job, JobCell};
use crate::Ctx;
use crate::fault::{self, At, Who};
use crate::log::format::{RECORD_MAX, Stream};
use crate::log::read::{Carry, Cursor, Held, Hint, Item, Place, Reader, lowest};
use crate::pipes::Verdict;
use crate::proc::{self, locked};
use crate::reads;
use crate::spool::Spool;
use crate::watch::{Hub, Wake};

/// The most stderr ranges of one answer: it stops before the next.
const RANGES_MAX: usize = 1024;

#[derive(Default)]
pub(crate) struct Output {
    /// Where the job's log is, until it is removed or dropped; `None` for a job with none.
    pub spool: Option<Spool>,
    /// The spool's files: an ended job's `fsync` holds them, and a deletion takes them before it unlinks.
    pub files: Arc<Mutex<()>>,
    /// Where reads of the log have been.
    warm: Places,
    /// A test's job writes its own log, here.
    #[cfg(test)]
    pub(crate) test: Option<(tempfile::TempDir, Option<crate::log::write::Writer>)>,
}

pub(crate) type Shared = Arc<Mutex<Output>>;
pub(crate) type Guard = OwnedMutexGuard<Output>;

/// A job's log, held open without its output's lock.
#[derive(Clone)]
pub(crate) struct LogAt {
    dir: PathBuf,
    /// Keeps the descriptor `dir` goes through.
    _hold: Option<Arc<OwnedFd>>,
    warm: Places,
}

/// How far apart the places kept are, and how many: a read walks at most about this far to its offset.
const NEAR: u64 = 8 * 1024;
const PLACES: usize = 40;
/// How many segments' first offsets a request keeps: 64 MiB of log.
const STARTS_MAX: usize = 256;

/// What reads of a job's log have found, so that the next need not look for it again: records to begin at,
/// ascending by offset, and, once it is read, its newest segment held open. Under a lock of its
/// own, taken for a lookup and never across I/O.
#[derive(Default)]
struct Warm {
    hints: Vec<Hint>,
    held: Option<Held>,
    /// The older segment last read, so that a search going through a segment opens it once, and a finished
    /// program's page read again takes no thread. A search takes one direction, so one is enough. A running job's
    /// is let go of when no request has it [`Pin`]ned: rotated away, its disk must come back.
    older: Option<Held>,
    /// While pinned: `(number, first offset)` of segments the requests have seen, so that a read below them
    /// lists nothing ([`Reader::below`]).
    starts: Vec<(u64, u64)>,
    /// While pinned: what the last read took of the file and gave none of.
    carry: Carry,
    /// Somebody read since the follower's last look.
    read: bool,
    /// The job writes no more: what is held stays the log's until the job is removed.
    finished: bool,
    /// The job is being removed: nothing is held again, except while a request has it [`Pin`]ned.
    removed: bool,
    /// Requests under way that read this output more than once.
    pins: u32,
}

/// A request that reads one output again and again (a search, a page of the logs): while it lasts, the segment
/// it opened is kept for its next read, a finished program's too, within [`HELD_MAX`]. Nothing is left after it.
pub(crate) struct Pin(Places);

impl Drop for Pin {
    fn drop(&mut self) {
        let mut warm = locked(&self.0);
        warm.pins -= 1;
        if warm.pins == 0 {
            warm.starts = Vec::new();
            warm.carry = Carry::default();
            if !warm.finished || warm.removed {
                warm.older = None;
            }
            if warm.removed {
                warm.held = None;
            }
        }
    }
}

impl Output {
    pub(crate) fn pin(&self) -> Pin {
        locked(&self.warm).pins += 1;
        Pin(self.warm.clone())
    }
}

/// The most outputs that hold a segment open at once, whatever the jobs and readers. Past it, the one that was
/// given its segment longest ago lets go, and its next read opens it again.
const HELD_MAX: usize = if cfg!(feature = "mut_log_held_unbounded") {
    usize::MAX
} else {
    16
};

/// Who holds a segment, the longest first.
static HOLDERS: std::sync::Mutex<Vec<std::sync::Weak<std::sync::Mutex<Warm>>>> =
    std::sync::Mutex::new(Vec::new());

/// Keep `held` open for the next read of the same output, among the [`HELD_MAX`]. A job being removed holds one
/// only while a request has it pinned.
fn hold(places: &Places, held: Held) {
    {
        let mut warm = locked(places);
        if warm.removed && warm.pins == 0 {
            return;
        }
        warm.held = Some(held);
        warm.read = true;
    }
    // Never a `Warm`'s lock held while this one is taken.
    let mut holders = locked(&HOLDERS);
    holders.retain(|h| {
        h.upgrade()
            .is_some_and(|other| !Arc::ptr_eq(&other, places))
    });
    holders.push(Arc::downgrade(places));
    while holders.len() > HELD_MAX {
        if let Some(oldest) = holders.remove(0).upgrade() {
            let mut oldest = locked(&oldest);
            (oldest.held, oldest.older) = (None, None);
            oldest.carry = Carry::default();
        }
    }
}

type Places = Arc<std::sync::Mutex<Warm>>;

impl Warm {
    /// A look stands at `place`. A segment that is no longer the newest is let go of: retention may delete it,
    /// and its disk must come back. One nobody read since the follower's last look (`woken`: this is one; a
    /// reader's own look comes before its read and says nothing) is let go of too.
    fn looked(&mut self, place: Option<Place>, woken: bool) {
        let at = place.and_then(|p| p.hint()).map(|h| h.number);
        if (woken && !std::mem::take(&mut self.read))
            || self.held.as_ref().is_some_and(|h| Some(h.number) != at)
        {
            self.held = None;
        }
    }

    /// The job is being removed: its disk must come back.
    fn remove(&mut self) {
        self.removed = true;
        if self.pins == 0 {
            (self.held, self.older) = (None, None);
        }
    }

    /// The last record kept at or before `off`.
    fn near(&self, off: u64) -> Option<Hint> {
        let i = self.hints.partition_point(|h| h.off <= off);
        i.checked_sub(1).map(|i| self.hints[i])
    }

    /// For a read of a request that will read again: it is given back with [`Self::put_carry`].
    fn take_carry(&mut self) -> Option<Carry> {
        (self.pins > 0).then(|| std::mem::take(&mut self.carry))
    }

    fn put_carry(&mut self, carry: Option<Carry>) {
        if let Some(carry) = carry
            && self.pins > 0
            && self.held.is_some()
        {
            self.carry = carry;
        }
    }

    /// Keep the records a read passed, the last first: what is kept last is never the one let go of to make room,
    /// and that is where the read began, so that the same read again finds it.
    fn note_all(&mut self, passed: Vec<Hint>) {
        passed.into_iter().rev().for_each(|h| self.note(h));
    }

    /// Keep `h`: it takes the place of the one before it when the two before are still close, so that the last
    /// two places a follower stood at are both there.
    fn note(&mut self, h: Hint) {
        let i = self.hints.partition_point(|k| k.off < h.off);
        // After a segment's last record and before the next one's first is one offset in two segments: the later
        // is where a read from it goes on, so the earlier never takes its place.
        if let Some(k) = self.hints.get_mut(i).filter(|k| k.off == h.off) {
            if k.number <= h.number {
                *k = h;
            }
            return;
        }
        if i >= 2 && h.off - self.hints[i - 2].off < NEAR {
            self.hints[i - 1] = h;
            return;
        }
        self.hints.insert(i, h);
        if self.hints.len() > PLACES {
            // The oldest output goes first, as the log's does; never the one just kept, or a search that goes back
            // would find none of its own.
            self.hints
                .remove(if i == 0 && !cfg!(feature = "mut_log_places_lowest") {
                    PLACES
                } else {
                    0
                });
        }
    }
}

impl Output {
    pub fn new(spool: Spool) -> Self {
        Self {
            spool: Some(spool),
            ..Self::default()
        }
    }

    pub fn shared(self) -> Shared {
        Arc::new(Mutex::new(self))
    }

    pub(crate) fn log(&self) -> Option<LogAt> {
        #[cfg(test)]
        if let Some((dir, _)) = &self.test {
            return Some(LogAt {
                dir: dir.path().join(crate::log::write::DIR),
                _hold: None,
                warm: self.warm.clone(),
            });
        }
        self.spool.as_ref().map(|s| LogAt {
            dir: s.log_dir(),
            _hold: Some(s.guard()),
            warm: self.warm.clone(),
        })
    }
}

/// How far a job's output goes, as its cell publishes it.
#[derive(Clone, Copy)]
pub(crate) struct Upto {
    pub end: u64,
    /// Nothing more will be written: what the log lacks below `end` is a gap.
    pub ended: bool,
}

impl Upto {
    pub fn of(j: &Job) -> Self {
        Self {
            end: j.out_end,
            ended: j.k.ended(),
        }
    }
}

/// When each record of a window was read: `(its first offset in the window, unix ns)`, ascending.
#[derive(Default)]
pub(crate) struct Marks(Vec<(u64, u64)>);

impl Marks {
    /// The time of the record that holds `off`, if a window had it.
    pub fn time_at(&self, off: u64) -> Option<u64> {
        let i = self.0.partition_point(|&(at, _)| at <= off);
        i.checked_sub(1).map(|i| self.0[i].1)
    }

    /// Keep what says the time of each of `keep` and no more, then take in a window's.
    pub fn take(&mut self, keep: impl IntoIterator<Item = u64>, window: Marks) {
        let mut kept: Vec<(u64, u64)> = keep
            .into_iter()
            .filter_map(|off| {
                let i = self.0.partition_point(|&(at, _)| at <= off);
                i.checked_sub(1).map(|i| self.0[i])
            })
            .collect();
        kept.sort_unstable();
        kept.dedup();
        let from = window.0.first().map_or(u64::MAX, |m| m.0);
        kept.retain(|m| m.0 < from);
        kept.extend(window.0);
        self.0 = kept;
    }
}

/// Bytes of a job's output from `from`, which is past the offset asked for when what was there is gone.
#[derive(Default)]
pub(crate) struct Window {
    pub from: u64,
    /// A caller that reads on hands the same allocation back ([`read_checked`]).
    pub data: BytesMut,
    /// For each stream, whether its first byte at or after `from` starts a line. Of a window with data.
    pub starts: [bool; 2],
    /// `(start, length)` of each run of stderr in `data`.
    pub stderr: Vec<(u64, u64)>,
    pub marks: Marks,
}

/// One read of a job's log, on a thread that may block. `place` is a follower's: where its last read
/// stopped, so that the next costs no listing.
fn read_log(
    at: Option<&LogAt>,
    upto: Upto,
    offset: u64,
    max: usize,
    whole_records: bool,
    place: &mut Option<Place>,
    into: BytesMut,
) -> std::io::Result<Window> {
    let mut w = Window {
        from: offset,
        data: into,
        ..Window::default()
    };
    let Some(at) = at else {
        // No log at all: an ended job's output is gone whole.
        if upto.ended {
            w.from = offset.max(upto.end);
        }
        return Ok(w);
    };
    let max = usize::try_from(upto.end.saturating_sub(offset)).map_or(max, |n| n.min(max));
    if max == 0 {
        return Ok(w);
    }
    let (mut reader, mut listed) = (Reader::new(), Reader::new());
    let at_place = place.take().filter(|p| p.off == offset && !upto.ended);
    let near = locked(&at.warm).near(offset);
    let (mut starts, carry) = {
        let mut warm = locked(&at.warm);
        (warm.starts.clone(), warm.take_carry())
    };
    // As far as this read can go: its window, and in whole records the one that ends it.
    let reach = (max as u64).saturating_add(RECORD_MAX as u64);
    let known = match at_place {
        Some(_) => None,
        None => reader.below(&at.dir, &mut starts, offset, reach)?,
    };
    let mut log = match (known, at_place) {
        (Some(log), _) => log,
        (None, Some(p)) => Reader::follow(&mut listed, &at.dir, p)?,
        (None, None) => Reader::open(&mut listed, &at.dir, || Ok(upto.ended.then_some(upto.end)))?,
    };
    let from = at_place.unwrap_or_else(|| match near {
        Some(h) => Place::seeded(offset, h),
        None => offset.into(),
    });
    let newest = log.newest_held();
    log.keep_carry(carry);
    let mut cursor = log.read(from);
    let mut passed = Vec::new();
    let whole = gather(&mut cursor, upto, max, whole_records, &mut w, &mut passed)?;
    *place = whole.then(|| cursor.place());
    let older = cursor.older_held();
    cursor.add_starts(&mut starts);
    let carry = cursor.take_carry();
    // Held first: what is kept beside a newest segment is kept only while that one is, so [`HELD_MAX`] bounds it.
    if let Some(held) = newest {
        hold(&at.warm, held);
    }
    let mut warm = locked(&at.warm);
    warm.put_carry(carry);
    warm.note_all(passed);
    warm.finished |= upto.ended;
    if warm.pins > 0 {
        if starts.len() > STARTS_MAX {
            starts.drain(..starts.len() - STARTS_MAX);
        }
        warm.starts = starts;
    }
    if (warm.pins > 0 || warm.finished) && warm.held.is_some() {
        warm.older = older.or_else(|| warm.older.take());
    }
    drop(warm);
    Ok(w)
}

/// Fill `w` from `cursor` up to `max` bytes, noting in `passed` the records it was at. Whether the last record
/// was given whole, so that the cursor's place is where this window ends.
fn gather(
    cursor: &mut Cursor<'_>,
    upto: Upto,
    max: usize,
    whole_records: bool,
    w: &mut Window,
    passed: &mut Vec<Hint>,
) -> std::io::Result<bool> {
    // Room for all of it at once: a buffer that grows copies what it holds. Of one handed back, this takes its
    // memory again where no slice of it is still held.
    let past = if whole_records { RECORD_MAX } else { 0 };
    let held = upto.end.saturating_sub(w.from);
    w.data
        .reserve(usize::try_from(held).map_or(max, |n| n.min(max + past)));
    // Whether the last record was given whole, so that the cursor's place is where this window ends.
    let mut whole = true;
    loop {
        if let Some(h) = cursor.place().hint()
            && passed
                .last()
                .is_none_or(|l| h.off.saturating_sub(l.off) >= NEAR)
        {
            passed.push(h);
        }
        match cursor.next() {
            Ok(Some(Item::Gap { to, .. })) => {
                if !w.data.is_empty() {
                    whole = false;
                    break;
                }
                w.from = to.min(upto.end);
                if to >= upto.end {
                    break;
                }
            }
            Ok(Some(Item::Data {
                off,
                stream,
                time,
                bytes,
                ..
            })) => {
                if off >= upto.end {
                    break;
                }
                let first = w.data.is_empty();
                if first {
                    w.from = off;
                }
                let len = w.data.len();
                let left = usize::try_from(upto.end - off).unwrap_or(usize::MAX);
                let room = if whole_records && !cfg!(feature = "mut_log_windows_split") {
                    bytes.len()
                } else {
                    max - len
                };
                let n = bytes.len().min(room).min(left);
                if stream == Stream::Stderr {
                    let full = w.stderr.len() == RANGES_MAX;
                    match w.stderr.last_mut() {
                        Some(last) if last.0 + last.1 == off => last.1 += n as u64,
                        _ if full => {
                            whole = false;
                            break;
                        }
                        _ => w.stderr.push((off, n as u64)),
                    }
                }
                w.marks.0.push((off, time.saturating_mul(1000)));
                w.data.extend_from_slice(&bytes[..n]);
                whole = n == bytes.len();
                if first {
                    w.starts = cursor.starts();
                    // Where these records begin: one long record can be the whole window, and then only its end
                    // would be kept.
                    passed.extend(cursor.place().hint());
                }
                let full = if whole_records && !cfg!(feature = "mut_log_windows_split") {
                    // Ending where the buffer does: a window that ends inside one has the next read, and check,
                    // all of it again.
                    w.data.len() >= max / 2 && cursor.drained()
                } else {
                    w.data.len() >= max
                };
                if full {
                    break;
                }
            }
            Ok(None) => break,
            // What came before is answered; the read that goes on from it is told.
            Err(e) if w.data.is_empty() => return Err(e),
            Err(_) => {
                whole = false;
                break;
            }
        }
    }
    passed.extend(cursor.place().hint());
    Ok(whole)
}

thread_local! {
    /// The reader of the reads made where they are asked for.
    static HERE: std::cell::RefCell<Reader> = std::cell::RefCell::default();
}

/// Whether a read on the runtime ended for want of a disk read, which a thread then makes: the page cache does
/// not hold it, or the file system cannot say. Any other failure is the caller's.
fn owes_the_disk(e: &std::io::Error) -> bool {
    use std::io::ErrorKind::{Unsupported, WouldBlock};
    cfg!(feature = "mut_log_nowait_swallowed") || matches!(e.kind(), WouldBlock | Unsupported)
}

/// [`read_log`] where it is asked for, on the runtime: of the segment held, from a place in it, and only what
/// the page cache holds, so that no disk is waited for. `None`: it takes more than that.
fn read_held(
    at: Option<&LogAt>,
    upto: Upto,
    offset: u64,
    max: usize,
    whole_records: bool,
    place: &mut Option<Place>,
    into: &mut BytesMut,
) -> Option<std::io::Result<Window>> {
    let at = at?;
    if cfg!(feature = "mut_log_read_on_thread") {
        return None;
    }
    let max = usize::try_from(upto.end.checked_sub(offset)?).map_or(max, |n| n.min(max));
    if max == 0 {
        return None;
    }
    let (held, from) = {
        let mut warm = locked(&at.warm);
        warm.read = true;
        let at_place = place.filter(|p| p.off == offset);
        let hint = at_place
            .and_then(|p| p.hint())
            .or_else(|| warm.near(offset))?;
        let held = [&warm.held, &warm.older]
            .into_iter()
            .flatten()
            .find(|h| h.number == hint.number && hint.off <= offset)?
            .clone();
        let from = at_place
            .filter(|p| p.hint() == Some(hint))
            .unwrap_or_else(|| Place::seeded(offset, hint));
        (held, from)
    };
    HERE.with(|reader| {
        let mut reader = reader.try_borrow_mut().ok()?;
        let mut log = reader.held(&held);
        log.keep_carry(locked(&at.warm).take_carry());
        let mut cursor = log.read(from);
        let mut w = Window {
            from: offset,
            data: std::mem::take(into),
            ..Window::default()
        };
        let mut passed = Vec::new();
        let gathered = gather(&mut cursor, upto, max, whole_records, &mut w, &mut passed);
        locked(&at.warm).put_carry(cursor.take_carry());
        let whole = match gathered {
            Ok(whole) => whole,
            Err(e) if owes_the_disk(&e) => {
                give_back(w, into);
                return None;
            }
            Err(e) => return Some(Err(e)),
        };
        // Short: the segment ends here, or a gap, or a disk read is owed. The long way says which.
        let least = if whole_records { max / 2 } else { max };
        if w.from != offset || w.data.len() < least {
            give_back(w, into);
            return None;
        }
        *place = whole.then(|| cursor.place());
        // Where this read ended is where the next begins: without it every read on the runtime starts over from
        // the last record a thread's read kept.
        if !cfg!(feature = "mut_log_held_notes_nothing") {
            let mut warm = locked(&at.warm);
            warm.note_all(passed);
        }
        Some(Ok(w))
    })
}

/// A read on the runtime that a thread must make after all: its buffer is for that read.
fn give_back(w: Window, into: &mut BytesMut) {
    *into = w.data;
    into.clear();
}

/// No place or no thread for a read: it fails as one the disk refused does.
fn no_reader() -> std::io::Error {
    std::io::Error::other("no reader is free")
}

/// [`read_log`] on a reader thread ([`reads`]), holding the output's lock, which is handed back. `None`: it
/// panicked.
pub(crate) async fn read_checked(
    out: Guard,
    upto: Upto,
    offset: u64,
    max: usize,
    whole_records: bool,
    mut into: BytesMut,
) -> Option<(Guard, std::io::Result<Window>)> {
    let at = out.log();
    if let Some(w) = read_held(
        at.as_ref(),
        upto,
        offset,
        max,
        whole_records,
        &mut None,
        &mut into,
    ) {
        // A search that stays on the runtime still lets the others run.
        tokio::task::yield_now().await;
        return Some((out, w));
    }
    reads::run(out, move |out| {
        let w = read_log(
            at.as_ref(),
            upto,
            offset,
            max,
            whole_records,
            &mut None,
            into,
        );
        Some((out, w))
    })
    .await
    .unwrap_or_else(|out| Some((out, Err(no_reader()))))
}

/// [`read_checked`] for a caller that may wait on its client before it looks at the answer: the lock is let go
/// of by whoever read, never handed back.
pub(crate) async fn window(
    out: Guard,
    upto: Upto,
    offset: u64,
    max: usize,
    mut place: Option<Place>,
) -> Option<(std::io::Result<Window>, Option<Place>)> {
    let at = out.log();
    let mut into = BytesMut::new();
    if let Some(w) = read_held(at.as_ref(), upto, offset, max, false, &mut place, &mut into) {
        return Some((w, place));
    }
    reads::run(out, move |out| {
        let _held = out;
        let w = read_log(at.as_ref(), upto, offset, max, false, &mut place, into);
        Some((w, place))
    })
    .await
    .unwrap_or_else(|_| Some((Err(no_reader()), None)))
}

/// What a question of the log answered, and the lock it was asked under; `None`: the thread that had both
/// panicked.
type Answered<T> = Option<(Guard, std::io::Result<T>)>;

/// A question of the log that reads no window, on a reader thread.
async fn ask<T: Send + 'static>(
    out: Guard,
    ended: Option<u64>,
    f: impl FnOnce(&mut crate::log::read::Log<'_>, &LogAt) -> std::io::Result<T> + Send + 'static,
) -> Answered<Option<T>> {
    let at = out.log();
    reads::run(out, move |out| {
        let answer = at.map(|at| {
            let mut reader = Reader::new();
            let mut log = reader.open(&at.dir, || Ok(ended))?;
            f(&mut log, &at)
        });
        Some((out, answer.transpose()))
    })
    .await
    .unwrap_or_else(|out| Some((out, Err(no_reader()))))
}

/// The offset from which what was read at `ns` or later can be.
pub(crate) async fn since(out: Guard, upto: Upto, ns: u64) -> Answered<u64> {
    let (out, answer) = ask(out, upto.ended.then_some(upto.end), move |log, _| {
        // A record says its time in microseconds: the first one at or past `ns`.
        log.first_at(ns.div_ceil(1000))
    })
    .await?;
    Some((out, answer.map(|a| a.flatten().unwrap_or(upto.end))))
}

/// What a look at a running job's log found, kept from one to the next.
#[derive(Default)]
struct Look {
    place: Option<Place>,
    /// The lowest segment's number and the offset of its first byte.
    lo: Option<(u64, u64)>,
    end: u64,
    /// The last record's time, unix microseconds.
    last: u64,
    /// The newest segments say nothing ([`crate::log::read::Log::torn`]).
    torn: bool,
    /// The last thing found was a loss.
    gap_last: bool,
}

impl Look {
    /// Take in what was written since the last one. A refusal keeps what was found before it.
    fn again(&mut self, at: &LogAt) -> std::io::Result<()> {
        if let Some(found) = lowest(&at.dir, self.lo.map(|l| l.0))? {
            self.lo = Some(found);
        }
        let mut reader = Reader::new();
        let place = match self.place {
            Some(p) => p,
            None => reader.open(&at.dir, || Ok(None))?.newest()?,
        };
        self.end = self.end.max(place.off);
        // Nothing was ever written and nothing is there: a read from 0 finds that without a claim.
        let mut log = reader.follow(&at.dir, place)?;
        self.torn = log.torn();
        // Only where the output ends is looked for: what is far behind that is the readers' to read.
        let place = log.near_end(place)?;
        self.take_in(at, log.read(place))
    }

    /// [`Look::again`] where it is asked, on the runtime: only what was appended to the segment held, and only
    /// what the page cache holds. `false`: it takes the long way, which goes on from what this found. For a log
    /// whose directory has not changed since the last long look: the same segments are there.
    fn again_here(&mut self, at: &LogAt) -> bool {
        if cfg!(feature = "mut_log_read_on_thread") {
            return false;
        }
        let Some(place) = self.place else {
            return false;
        };
        let Some(held) = locked(&at.warm).held.clone() else {
            return false;
        };
        if place.hint().is_none_or(|h| h.number != held.number) {
            return false;
        }
        HERE.with(|reader| {
            let Ok(mut reader) = reader.try_borrow_mut() else {
                return false;
            };
            let mut log = reader.held(&held);
            self.take_in(at, log.read(place)).is_ok()
        })
    }

    /// Read `cursor` to the end of what is there.
    fn take_in(&mut self, at: &LogAt, mut cursor: Cursor<'_>) -> std::io::Result<()> {
        loop {
            let (end, time) = match cursor.next() {
                Ok(Some(Item::Data {
                    off, bytes, time, ..
                })) => (off + bytes.len() as u64, Some(time)),
                Ok(Some(Item::Gap { to, .. })) => (to, None),
                Ok(None) => break,
                Err(e) => {
                    self.place = Some(cursor.place());
                    return Err(e);
                }
            };
            self.gap_last = time.is_none();
            self.end = self.end.max(end);
            self.last = time.unwrap_or(self.last).max(self.last);
        }
        self.place = Some(cursor.place());
        if let Some(h) = cursor.place().hint() {
            locked(&at.warm).note(h);
        }
        Ok(())
    }
}

/// [`Look::again`] on a reader thread.
async fn look_at(at: LogAt, look: &mut Look) -> std::io::Result<()> {
    let done = reads::look(std::mem::take(look), move |mut theirs| {
        let done = theirs.again(&at);
        Some((theirs, done))
    })
    .await;
    match done {
        Ok(Some((theirs, done))) => {
            *look = theirs;
            done
        }
        Ok(None) => Err(std::io::Error::other("the read panicked")),
        Err(unread) => {
            *look = unread;
            Err(no_reader())
        }
    }
}

/// How long a reader waits for the looks made for it: a job whose disk does not answer holds back no other's
/// answer for longer.
const FRESH: Duration = Duration::from_secs(1);

/// Look at each job's log before a reader is told where its output ends, so that what the log holds when the
/// reader asks is in the answer ([`UNWATCHED`] delays only looks nobody asked for). **Every answer that says
/// where a running job's output begins or ends comes after this.** A look that outlasts
/// [`FRESH`] goes on, and is published when it ends.
pub(crate) async fn fresh(ctx: &Arc<Ctx>, cells: impl IntoIterator<Item = JobCell>) {
    let looks: Vec<_> = cells
        .into_iter()
        .filter(|cell| {
            let j = locked(cell);
            j.follow.is_some() || j.unseen
        })
        .map(|cell| {
            let ctx = ctx.clone();
            tokio::spawn(async move {
                let follower = locked(&cell).follow.clone();
                let Some(f) = follower else {
                    return catch_up(&ctx, &cell).await;
                };
                // Bounded, so that readers of a job whose look hangs do not pile up behind it.
                if let Ok(look) = tokio::time::timeout(FRESH, f.look.lock()).await
                    && let Err(e) = f.look_held(look, &ctx, &cell, false).await
                {
                    crate::log_warn!("cannot read a job's output: {e}");
                }
            })
        })
        .collect();
    let all = async {
        for look in looks {
            let _ = look.await;
        }
    };
    let _ = tokio::time::timeout(FRESH, all).await;
}

/// Tell the cell what a look found. Whether anything a reader sees moved.
fn publish(j: &mut Job, look: &Look) -> bool {
    if j.tombstoned || j.k.removed {
        return false;
    }
    let (base, end) = (j.out_base, j.out_end);
    j.out_end = j.out_end.max(look.end);
    j.end_lost = look.gap_last || j.out_end > look.end;
    if let Some((_, lo)) = look.lo {
        j.out_base = j.out_base.max(lo.min(j.out_end));
    }
    j.last_ns = j.last_ns.max(look.last.saturating_mul(1000));
    (base, end) != (j.out_base, j.out_end)
}

/// The publisher of one running job's output. The cell holds it, and lets go of it at the job's end or
/// removal.
pub(crate) struct Follower {
    at: LogAt,
    look: Mutex<Look>,
    wake: Arc<Wake>,
    readers: Arc<Readers>,
    done: CancellationToken,
    watch: Option<(Arc<Hub>, WatchDescriptor)>,
}

impl Drop for Follower {
    fn drop(&mut self) {
        if let Some((hub, wd)) = self.watch.take() {
            hub.unwatch(wd);
        }
    }
}

/// How often a log with no watch is looked at, and the longest wait between tries of a refused read.
const POLL: Duration = Duration::from_millis(100);
const BACKOFF_MAX: Duration = Duration::from_secs(1);
/// How long a job nobody waits for is left between looks. A program that writes would otherwise wake its
/// follower by every write, and each wake costs far more than what it reads. A reader that waits is told of
/// every change, and one that asks looks for itself first ([`fresh`]). What may lag by this much is what nobody
/// asked for: a job's lowest offset after its keeper dropped segments, and the disk of a segment held for a
/// reader. It also bounds what a reader that asks has left to read: what was written in this long.
const UNWATCHED: Duration = Duration::from_secs(1);

fn rest() -> Duration {
    fault::knob(At::FollowRest, Who::Execd)
        .and_then(|ms| ms.parse().ok())
        .map_or(UNWATCHED, Duration::from_millis)
}

/// Who waits for one job to write.
#[derive(Default)]
struct Readers {
    waiting: AtomicUsize,
    /// One started to: ends the rest under way.
    came: tokio::sync::Notify,
}

/// A reader that waits for one job to write, for as long as it is held: that job's follower looks at every
/// write. No other job's follower is woken by it.
pub(crate) struct Watched(Arc<Readers>);

impl Drop for Watched {
    fn drop(&mut self) {
        self.0.waiting.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Watch `cell`'s job; `None` while it has no follower. Not for a reader that only asks ([`fresh`]).
pub(crate) fn watched(cell: &JobCell) -> Option<Watched> {
    if cfg!(feature = "mut_log_awaited_rests") {
        return None;
    }
    let readers = locked(cell).follow.as_ref()?.readers.clone();
    readers.waiting.fetch_add(1, Ordering::AcqRel);
    // A permit is stored for a follower that is not resting yet, so there is no moment at which this is lost.
    readers.came.notify_one();
    Some(Watched(readers))
}

/// The wait before the try after the `failed`th refused read: 20 ms, doubling, a second at most.
fn read_backoff(failed: u32) -> Duration {
    Duration::from_millis(10u64 << failed.min(7)).min(BACKOFF_MAX)
}

/// Follow the job's log, whose directory its keeper has made, until the job ends or is removed.
pub(crate) async fn follow(ctx: &Arc<Ctx>, cell: &JobCell) {
    let out = locked(cell).output.clone();
    let Some(at) = out.lock().await.log() else {
        return;
    };
    let wake = Arc::new(Wake::default());
    let watch = match ctx.hub.watch(&at.dir, &wake) {
        Ok(wd) => Some((ctx.hub.clone(), wd)),
        Err(e) => {
            crate::log_warn!("cannot watch a job's log, so it is polled: {e}");
            None
        }
    };
    let follower = Arc::new(Follower {
        at,
        look: Mutex::default(),
        wake,
        readers: Arc::default(),
        done: CancellationToken::new(),
        watch,
    });
    {
        let mut j = locked(cell);
        if j.k.removed || j.tombstoned {
            return;
        }
        j.follow = Some(follower.clone());
    }
    let (ctx, cell) = (ctx.clone(), cell.clone());
    let (looked, first) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        // The caller may stop waiting. `Some` until the first look, which waits for nothing.
        let mut first = Some(looked);
        let mut failed = 0u32;
        // Whether writes wake this: off only while it rests.
        let mut heard = follower.watch.is_some();
        let mut resting = false;
        // One wait and one look, so that a job's task holds room for one of each.
        loop {
            let mut woken = false;
            if first.is_none() {
                let (on, wait) = if resting {
                    (&follower.readers.came, Some(rest()))
                } else if failed > 0 {
                    (follower.wake.changes(), Some(read_backoff(failed)))
                } else {
                    (follower.wake.changes(), (!heard).then_some(POLL))
                };
                tokio::select! {
                    () = on.notified() => {}
                    () = tokio::time::sleep(wait.unwrap_or(POLL)), if wait.is_some() => {}
                    () = follower.done.cancelled() => return,
                }
                woken = !resting;
                if std::mem::take(&mut resting) {
                    heard = follower.hear_writes(true);
                }
            }
            match follower.catch_up(&ctx, &cell).await {
                // It wrote, and nobody waits to be told: it is likely to write again, so it is left alone,
                // and looked at once a rest for as long as that finds more. A job that stops is waited for.
                Ok(grew) => {
                    failed = 0;
                    if (woken || (grew && first.is_none()))
                        && heard
                        && follower.readers.waiting.load(Ordering::Acquire) == 0
                    {
                        heard = !follower.hear_writes(false);
                        resting = !heard;
                    }
                }
                Err(e) => {
                    if failed == 0 {
                        let mark = locked(&cell).mark.clone();
                        crate::log_error!("cannot read a job's output mark={mark}: {e}; retrying");
                    }
                    failed = failed.saturating_add(1);
                }
            }
            if let Some(looked) = first.take() {
                let _ = looked.send(());
            }
        }
    });
    // Before anyone is told of the job, what it already printed is there; but a disk that does not answer
    // holds no start: the look goes on, and is published when it ends.
    let _ = tokio::time::timeout(FRESH, first).await;
}

impl Follower {
    /// Have writes to the log wake the follower, or not. Whether that was done: a watch that cannot be changed
    /// is said, and the follower polls.
    fn hear_writes(&self, on: bool) -> bool {
        let Some((hub, _)) = &self.watch else {
            return false;
        };
        match hub.writes(&self.at.dir, on) {
            Ok(()) => true,
            // Stopped under us: a removed job's directory is gone, and nothing more is written.
            Err(_) if self.done.is_cancelled() => false,
            Err(e) => {
                crate::log_warn!("cannot change the watch of a job's log: {e}");
                false
            }
        }
    }

    /// Publish what the log holds now. Whether it held more than at the last look.
    pub(crate) async fn catch_up(&self, ctx: &Ctx, cell: &JobCell) -> std::io::Result<bool> {
        let look = self.look.lock().await;
        self.look_held(look, ctx, cell, true).await
    }

    async fn look_held(
        &self,
        mut look: MutexGuard<'_, Look>,
        ctx: &Ctx,
        cell: &JobCell,
        woken: bool,
    ) -> std::io::Result<bool> {
        // The end is [`finish`]'s to publish from here.
        if self.done.is_cancelled() {
            return Ok(false);
        }
        let before = look.end;
        // Taken first: a change after it is seen by the next look.
        let listed = self.watch.is_some() && !self.wake.listed();
        let done = if listed && look.again_here(&self.at) {
            Ok(())
        } else {
            let done = look_at(self.at.clone(), &mut look).await;
            if done.is_err() {
                self.wake.list_again();
            }
            done
        };
        locked(&self.at.warm).looked(look.place, woken);
        let moved = {
            let mut j = locked(cell);
            j.unseen &= done.is_err();
            publish(&mut j, &look)
        };
        if moved {
            ctx.jobs.bump_output();
        }
        done.map(|()| look.end > before)
    }

    pub(crate) fn stop(&self) {
        self.done.cancel();
    }
}

/// Publish what a job's log holds now: after its keeper was told to do something, or for a reader of a job
/// whose log has not been looked at yet. An ended job's end not known yet is settled by it.
pub(crate) async fn catch_up(ctx: &Arc<Ctx>, cell: &JobCell) {
    let (follower, unseen, ended, out) = {
        let j = locked(cell);
        (j.follow.clone(), j.unseen, j.k.ended(), j.output.clone())
    };
    if unseen && ended {
        finish(ctx, cell, true).await;
        if !locked(cell).unseen {
            ctx.save_jobs().await;
        }
        return;
    }
    let done = match follower {
        Some(f) => f.catch_up(ctx, cell).await.map(drop),
        None if unseen => match out.lock().await.log() {
            Some(at) => {
                let mut look = Look::default();
                let done = look_at(at, &mut look).await;
                if done.is_ok() {
                    let mut j = locked(cell);
                    j.unseen = false;
                    publish(&mut j, &look);
                }
                done
            }
            None => Ok(()),
        },
        None => Ok(()),
    };
    if let Err(e) = done {
        crate::log_warn!("cannot read a job's output: {e}");
    }
}

/// Publish what a job's log holds now, whoever watches it: for a reader that found every byte below the published
/// end gone, which only a newer end can answer.
pub(crate) async fn relook(ctx: &Ctx, cell: &JobCell) {
    let out = locked(cell).output.clone();
    let Some(at) = out.lock().await.log() else {
        return;
    };
    let mut look = Look::default();
    match look_at(at, &mut look).await {
        Ok(()) => {
            let moved = publish(&mut locked(cell), &look);
            if moved {
                ctx.jobs.bump_output();
            }
        }
        Err(e) => crate::log_warn!("cannot read a job's output: {e}"),
    }
}

/// What a start or a restart finds of a log before the server answers for it.
pub(crate) enum Looked {
    /// Published. `torn`: its newest segments say nothing.
    At { torn: bool },
    /// It could not be looked at: the job says so until it can be.
    Refused,
}

pub(crate) fn look_now(j: &mut Job, at: &LogAt) -> Looked {
    let mut look = Look::default();
    match look.again(at) {
        Ok(()) => {
            j.unseen = false;
            publish(j, &look);
            Looked::At { torn: look.torn }
        }
        Err(e) => {
            crate::log_error!("cannot read a job's output mark={}: {e}", j.mark);
            j.unseen = true;
            Looked::Refused
        }
    }
}

/// A loss moves the end past what the log shows: to where the keeper says the output ended, and a loss it
/// gives no end for is of unknown size, one byte. Never a clean end.
///
/// **The one place a loss moves an end**, from the log's and never from the end already told: however often it
/// is applied, at this start or the next, an end once told stays where it is.
fn tell_loss(j: &mut Job, stated: Option<u64>, log_end: u64) {
    let end = match stated {
        Some(end) if end > log_end => end,
        _ => log_end.saturating_add(1),
    };
    j.out_end = j.out_end.max(end);
    crate::log_error!(
        "a job's output is incomplete mark={} lost_bytes={}: readers see a gap",
        j.mark,
        j.out_end - log_end
    );
}

/// Publish where an ended job's output ends. **The end comes from the keeper's word, never from a look that
/// failed**: its verdict says it, and only with none (the keeper died) is it what the log shows. `log_end`:
/// `None` when the log could not be looked at; `unheard`: a loss no verdict says (the keeper ended holding
/// bytes, or the newest segments say nothing). `false`: the job's output is not known yet ([`Job::unseen`]).
///
/// That is so of every look that failed, a verdict or not: the end is only one of what a look publishes, and the
/// last line's time ([`Job::last_ns`]) is what a tail goes by. Kept from before the failure it would leave the
/// job's newest lines out of one for good, with no gap to say so.
pub(crate) fn settle_end(
    j: &mut Job,
    verdict: Option<Verdict>,
    log_end: Option<u64>,
    unheard: bool,
) -> bool {
    match (verdict, log_end) {
        // What the log lacks below it is a gap of its size.
        (Some(Verdict::Done(end)), _) => j.out_end = j.out_end.max(end),
        (Some(Verdict::Lost(end)), Some(log_end)) => tell_loss(j, Some(end), log_end),
        (Some(Verdict::Lost(end)), None) => {
            j.out_end = j.out_end.max(end);
            crate::log_error!(
                "a job's output is incomplete mark={} end={end}: readers see a gap",
                j.mark
            );
        }
        (None, Some(log_end)) if unheard => tell_loss(j, None, log_end),
        (None, Some(log_end)) => j.out_end = j.out_end.max(log_end),
        (None, None) => {}
    }
    // Past what the log shows is a loss too.
    j.end_lost |= log_end.is_none_or(|log_end| j.out_end > log_end);
    log_end.is_some()
}

/// The job's processes are gone and its keeper has answered: publish where its output ends, once and for good.
/// Idempotent. With no verdict and a log that cannot be read, the job's end is told with its output not known
/// yet ([`Job::unseen`]): reads are refused, and the next look that works, or the next start, settles it.
/// `once`: one look, for a reader that asks again; else as many as the kernel says (TR4, TR5).
pub(crate) async fn finish(ctx: &Arc<Ctx>, cell: &JobCell, once: bool) {
    let follower = locked(cell).follow.take();
    if let Some(f) = &follower {
        f.stop();
    }
    let out = locked(cell).output.clone();
    let (at, spool) = {
        let out = out.lock().await;
        (out.log(), out.spool.as_ref().map(Spool::access))
    };
    let said = locked(cell).said;
    // `None`: it could not be looked for. (A panicked thread answers that too.)
    let verdict = match (said, spool) {
        (None, Some(dir)) => {
            proc::off_runtime(proc::Spare::Wait, move || {
                crate::pipes::verdict_left(&dir).ok()
            })
            .await
        }
        (said, _) => Some(said),
    };
    let mut look = match &follower {
        Some(f) => std::mem::take(&mut *f.look.lock().await),
        None => Look::default(),
    };
    let mut looked = true;
    if let Some(at) = at {
        let warm = at.warm.clone();
        let mut failed = 0u32;
        while let Err(e) = look_at(at.clone(), &mut look).await {
            if locked(cell).k.removed {
                return;
            }
            if failed == 0 {
                let mark = locked(cell).mark.clone();
                crate::log_error!("cannot read a job's output mark={mark}: {e}");
            }
            failed = failed.saturating_add(1);
            if once || crate::job_kernel::tail::read_gives_up(true, failed) {
                looked = false;
                break;
            }
            tokio::time::sleep(read_backoff(failed)).await;
        }
        // No look comes after this one to let go of a segment that was deleted since a reader opened it.
        locked(&warm).looked(look.place, false);
    }
    {
        let mut j = locked(cell);
        if j.k.removed || j.tombstoned {
            return;
        }
        publish(&mut j, &look);
        let log_end = looked.then_some(look.end);
        // Nothing writes the log any more: a segment that says nothing is output that was lost.
        let unheard = look.torn || j.pipes_lost;
        j.unseen = match verdict {
            Some(verdict) => !settle_end(&mut j, verdict, log_end, unheard),
            None => true,
        };
    }
    ctx.jobs.bump_output();
}

/// The text job `j`'s writer is told to keep now: what it asked for, or less than the running jobs' level
/// ([`execd_jobs::running::level_retain`]).
pub(crate) fn limit_of(ctx: &Ctx, j: &Job) -> u64 {
    let level = ctx.jobs.running.level().load(Ordering::Acquire);
    execd_jobs::running::level_retain(j.retain as u64, level)
}

/// [`Output::files`] is all a deletion waits for: the spool goes, and a reader holding a segment finishes.
/// The cell is already marked (`removed`, or `tombstoned`). Blocking, for a thread of its own, and idempotent.
fn delete(out: &Mutex<Output>) {
    let (spool, files) = {
        let mut o = out.blocking_lock();
        locked(&o.warm).remove();
        (o.spool.take(), o.files.clone())
    };
    let _files = files.blocking_lock();
    if let Some(spool) = spool {
        spool.remove();
    }
}

/// Run `f`, which may block on an output's lock, on a thread of its own. `None`: no thread could be made, and
/// `f` did **not** run. It must not run on the runtime: a released lock is handed
/// to its next waiter, and a reader on the runtime lets go only once the runtime runs it, so the runtime blocking
/// on that lock would never wake. The caller's way out awaits the lock and then works with it held.
/// `Some(None)`: `f` panicked.
pub(crate) async fn try_thread<T: Send + 'static>(
    f: impl FnOnce() -> T + Send + 'static,
) -> Option<Option<T>> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let f = crate::fault::context::carried_fn(f);
    fault::io(At::OutputThread, Who::Execd, || {
        std::thread::Builder::new()
            .name("execd-output".into())
            .stack_size(256 << 10)
            .spawn(move || {
                let _ = tx.send(f());
            })
    })
    .ok()?;
    Some(rx.await.ok())
}

/// [`delete`] each output, off the runtime; where no thread can be made, each lock awaited here and each spool removed
/// on a spare (a process at its limit still removes its jobs). `false`: the deletion panicked.
pub(crate) async fn delete_all(outputs: Vec<Shared>) -> bool {
    let theirs = outputs.clone();
    match try_thread(move || theirs.iter().for_each(|out| delete(out))).await {
        Some(ran) => ran.is_some(),
        None => {
            for out in &outputs {
                let (spool, files) = {
                    let mut o = out.lock().await;
                    locked(&o.warm).remove();
                    (o.spool.take(), o.files.clone())
                };
                let files = files.lock_owned().await;
                if let Some(spool) = spool {
                    let removed = proc::off_runtime(proc::Spare::Wait, move || {
                        let _files = files;
                        spool.remove();
                        true
                    })
                    .await;
                    if !removed {
                        return false;
                    }
                }
            }
            true
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
fn at_of(output: &Shared) -> LogAt {
    output.try_lock().expect("unshared").log().expect("a log")
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
impl Job {
    /// What a keeper and the follower do, for a test's job: append at `ns`, and publish.
    pub(crate) fn push_at(&mut self, data: &[u8], stderr: bool, ns: u64) {
        self.keep(data, stderr, ns);
        assert!(matches!(
            look_now(self, &at_of(&self.output)),
            Looked::At { torn: false }
        ));
    }

    /// What a keeper does alone: the log has `data`, and may have dropped what was old, before the job's numbers
    /// say either.
    pub(crate) fn keep(&mut self, data: &[u8], stderr: bool, ns: u64) {
        let mut o = self.output.try_lock().expect("unshared");
        keep_in(&mut o, self.retain as u64, data, stderr, ns);
    }
}

/// [`Job::keep`], under the output's lock.
#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
fn keep_in(o: &mut Output, retain: u64, data: &[u8], stderr: bool, ns: u64) {
    use crate::log::format::RECORD;
    use std::os::fd::AsFd as _;
    let (_, writer) = o.test.get_or_insert_with(|| {
        let dir = tempfile::tempdir().unwrap();
        let spool = std::fs::File::open(dir.path()).unwrap();
        let writer = crate::log::write::Writer::sized(
            spool.as_fd(),
            "test",
            retain,
            (retain / 4).clamp(1, crate::log::format::SEGMENT),
        )
        .unwrap();
        (dir, Some(writer))
    });
    let writer = writer.as_mut().expect("not ended");
    for piece in data.chunks(crate::log::format::RECORD_MAX) {
        let mut frame = vec![0; RECORD];
        frame.extend_from_slice(piece);
        let stream = if stderr {
            Stream::Stderr
        } else {
            Stream::Stdout
        };
        writer
            .ready()
            .unwrap()
            .append(stream, &mut frame, ns / 1000)
            .unwrap();
    }
}

/// [`Job::push_at`] while reads of the job go on, from a thread that may block: the output's lock is taken before
/// the cell's, as the readers do.
#[cfg(test)]
#[allow(clippy::expect_used)]
pub(crate) fn push_running(cell: &JobCell, data: &[u8], stderr: bool, ns: u64) {
    let (shared, retain) = {
        let j = locked(cell);
        (j.output.clone(), j.retain as u64)
    };
    let mut o = shared.blocking_lock();
    keep_in(&mut o, retain, data, stderr, ns);
    let at = o.log().expect("a log");
    look_now(&mut locked(cell), &at);
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
impl Job {
    pub(crate) fn push(&mut self, data: &[u8], stderr: bool) {
        self.push_at(data, stderr, crate::stamp::now_ns());
    }

    pub(crate) fn window(&self, offset: u64, max: usize) -> Window {
        let at = self.output.try_lock().expect("unshared").log();
        let into = BytesMut::new();
        read_log(
            at.as_ref(),
            Upto::of(self),
            offset,
            max,
            false,
            &mut None,
            into,
        )
        .expect("readable")
    }
}
