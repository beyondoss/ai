//! execd's one log, as pure decisions. A job's output is a log of **segments**, numbered for ever. One process (the
//! output keeper) appends to the newest, starts the next, and deletes the oldest; a segment is never written over.
//! Another (execd) reads them. A [`Block`] here is what a reader saw of one segment.
//!
//! **The check.** Every header and record carries a checksum over its segment number, its text offset and what it
//! holds. The shell computes it for the segment and offset it expects, and hands the kernel only the outcome
//! ([`Look`]). It is what tells a torn last record, a tail a power cut left as zeros and a damaged disk from output.
//! A segment is never overwritten, so it guards no reader against the writer.
//!
//! **The one assumption** is [`honest`]: what checks for a segment and an offset is what the writer wrote there. It
//! is false for one in 2^32 of the candidates that are not (a 32-bit checksum), and a reader tests one candidate a
//! segment before it gives the segment up. Every theorem about *content* has it as a hypothesis; nothing else does.
//!
//! **What the shell owes, which the kernel cannot see** (`tests/model.rs` holds it to them):
//! - It lists the directory and **opens the newest segment listed first**, and keeps it open. One with no header yet is
//!   stepped down from. One that is not there was deleted since the listing: list again ([`list_again`]), and after
//!   [`LISTINGS`] answer [`Listed::Outrun`]. An empty listing where `from` is past 0 is the same.
//! - It looks at nothing past that newest: the writer makes a segment only when the one before is finished, so every
//!   one below was whole before it was looked at. What does not check in one is lost and not still on its way.
//! - A listing is not atomic, so the range is only a range: it opens the numbers **below** its lowest, down to the first
//!   that is not there (the writer deletes oldest first), then each number up to the newest **by name**, one at a time.
//! - A segment that is not found was deleted (or lost its name to a power cut): [`Look::Nothing`]. Any other refusal
//!   to open, read or list is [`Look::Failed`] or [`Listed::Failed`], and is never a reason to delete.
//! - A segment is handed to [`read`] one at a time, in slices if long, the next slice's head [`next_head`].
//! - For an ended job it appends a block with `head: Gone(end)`, the end its ledger row saved: nothing else would
//!   tell that the newest segment is damaged or torn. It reads that end **before** it lists: an end saved after the
//!   listing covers segments the listing does not, and would be told as a gap over bytes that are there.
//! - It holds no segment open while it waits for a client; two while it reads, the newest and the one it is at.
//!
//! **Disk.** The writer asks [`retire`] after every record, so the text on disk is at least the limit (L1) and
//! under the limit and one segment. Each reader pins at most the two it has open, deleted or not.
//!
//! **Progress, against a writer that never stops.** A read that opened its newest segment ends at or past where that
//! one begins (L9) and gives what it held when opened (L5): bytes, or a gap of the exact size up to them and then
//! bytes. A read that could not open one says so. To be outrun the writer has to write its whole limit between a
//! listing and the next open, each time.
//!
//! **Damage** inside a record is what the checksum catches: the segment is given up from there, and the next header
//! says how much. **Several readers** share nothing: each lists, opens and keeps its own place; all one does to
//! another is pin, by an open file, a segment the writer deleted.
//! **Disk.** The writer asks [`retire`] after every record, so the text on disk is at least the limit (L1) and
//! under the limit and one segment. A reader holds at most the one segment it is reading, deleted or not: with `r`
//! readers, at most `r` segments more, for as long as one read of a segment takes.
//!
//! | | property | function |
//! |---|---|---|
//! | L1 | what is dropped never leaves less than the text limit, unless the block cap is met; and all that can go, goes | [`retire`] |
//! | L2 | an answer covers `[from, end)` exactly, in order: bytes, or a gap that says how many | [`read`] |
//! | L3 | every byte given is inside a record that checked, after records that checked, in a block whose header did | [`read`] |
//! | L4 | "could not look" refuses the answer at that place; it is never nothing there, a gap or the end | [`read`] |
//! | L5 | complete: every record that checks is given, and no gap covers one | [`read`] |
//! | L6 | with [`honest`], the bytes given are the bytes written, at the offsets they were written | [`lemma_honest`] |
//! | L7 | a directory that could not be listed refuses; it is never an empty log | [`read_log`] |
//! | L8 | an answer ends at or past every record that checks in what it was given | [`read`] |
//! | L9 | the ranking: an answer ends at or past every header's offset and every gone segment's end | [`read`] |
//! | L10 | a segment fed in slices: each slice begins where the records before it end | [`next_head`] |
//! | L11 | after a gap, what is dropped of a stream is the rest of the line it was in, up to its newline | [`fragment`] |
//! | L12 | a reader the writer outran is told so and keeps its place; never an empty answer | [`read_log`] |

// The proofs index `Vec`s; a slice would be one more view to prove through.
#![allow(clippy::ptr_arg)]

use vstd::prelude::*;

verus! {

/// What one look at the store answered. The shell judges a header or a record with its checksum, for the block and
/// offset it expects.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Look {
    /// It checks: a header's text offset, or a record's length.
    Seen(u64),
    /// Nothing that checks is there.
    Nothing,
    /// A segment's only, in place of its header: the segment is not there, and its bytes ended at this offset. The
    /// shell knows the offset without opening it.
    Gone(u64),
    /// Could not look. Never the same as [`Look::Nothing`].
    Failed,
}

/// One block as a reader finds it.
pub struct Block {
    /// The text offset of its first record, from its header.
    pub head: Look,
    /// Its records in order, each with its length.
    pub recs: Vec<Look>,
}

/// What listing a log's directory gave: its segments, oldest first, as looked at.
pub enum Listed {
    Seen(Vec<Block>),
    /// Could not list it. Not the same as a directory that is not there, which holds nothing.
    Failed,
    /// The newest segment listed was deleted before it could be opened, [`LISTINGS`] times over: the output is
    /// written faster than it can be read. Not an empty answer, which would look like nothing new.
    Outrun,
}

/// How often one read lists before it answers [`Listed::Outrun`].
pub const LISTINGS: u8 = 3;

/// Whether a reader whose newest segment was gone lists again, having listed `listed` times of `most`.
pub fn list_again(listed: u8, most: u8) -> (r: bool)
    ensures
        r <==> listed < most,
{
    listed < most
}

/// What a reader saw of segment `at`'s header while it looks, from the highest number listed down, for the newest
/// segment that says something.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Newest {
    Says,
    /// There, with no header that checks: one being made, or one a power cut left.
    Silent,
    Absent,
    Failed,
}

/// What it does then.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Step {
    /// Hold this one as the newest. (A refused look: the cursor that reaches it says so.)
    Take,
    /// Look at the number below.
    Below,
    /// A number below the newest listed is not there: look at the newest listed again ([`past_hole`]).
    AskTop,
    /// The writer outran the listing: list again ([`list_again`]).
    ListAgain,
    /// Down to the lowest, and none says anything.
    Nothing,
}

pub fn newest_step(at: u64, lo: u64, top: u64, seen: Newest) -> (r: Step)
    requires
        lo <= at <= top,
    ensures
        r == Step::Take <==> (seen == Newest::Says || seen == Newest::Failed),
        r == Step::ListAgain <==> (seen == Newest::Absent && at == top),
        r == Step::AskTop <==> (seen == Newest::Absent && at < top),
        r == Step::Below ==> at > lo,
        r == Step::Nothing ==> at == lo,
{
    match seen {
        Newest::Says | Newest::Failed => Step::Take,
        Newest::Absent => if at == top || cfg!(feature = "mut_hole_is_outrun") {
            Step::ListAgain
        } else {
            Step::AskTop
        },
        Newest::Silent => if at > lo {
            Step::Below
        } else {
            Step::Nothing
        },
    }
}

/// `at`, below the newest listed, is not there. A power cut lost the name, and listing again would find the same
/// for ever; or the writer deleted it since the listing. **The writer deletes the number below `top` only after
/// a record in `top`**, so `top` still silent, looked at after `at`, says it was not the writer.
pub fn past_hole(at: u64, lo: u64, top: Newest) -> (r: Step)
    requires
        lo <= at,
    ensures
        r == Step::Below ==> at > lo,
        r == Step::Nothing ==> at == lo,
        (r == Step::Below || r == Step::Nothing) <==> top == Newest::Silent,
        r != Step::Below && r != Step::Nothing ==> r == Step::ListAgain,
{
    let silent = match top {
        Newest::Silent => true,
        _ => cfg!(feature = "mut_hole_unasked"),
    };
    if !silent {
        Step::ListAgain
    } else if at > lo {
        Step::Below
    } else {
        Step::Nothing
    }
}

/// The first newline of `b`, or its length.
pub open spec fn newline(b: Seq<u8>, i: int) -> int
    decreases b.len() - i,
{
    if i >= b.len() {
        b.len() as int
    } else if b[i] == 10u8 {
        i
    } else {
        newline(b, i + 1)
    }
}

/// L11: what of `bytes`, the next of one stream, is the rest of a line whose start was lost, and is dropped. `resumed`:
/// these are the first bytes of the stream after a gap (or the first a reader is given), and the header of the segment
/// where output resumes says whether the stream was mid-line there. Otherwise `skipping` is what the last call
/// answered. Answers how many of the first bytes to drop, and whether the next bytes are still of that line.
pub fn fragment(resumed: Option<bool>, skipping: bool, bytes: &[u8]) -> (r: (usize, bool))
    ensures
        ({
            let skip = match resumed {
                Some(mid) => mid,
                None => skipping,
            };
            &&& !skip ==> r.0 == 0 && !r.1
            &&& skip && newline(bytes@, 0) < bytes@.len() ==> r.0 == newline(bytes@, 0) + 1 && !r.1
            &&& skip && newline(bytes@, 0) >= bytes@.len() ==> r.0 == bytes@.len() && r.1
        }),
{
    let skip = match resumed {
        Some(mid) => mid,
        None => skipping,
    };
    if !skip || cfg!(feature = "mut_fragment_kept") {
        return (0, false);
    }
    let mut i: usize = 0;
    while i < bytes.len()
        invariant
            i <= bytes@.len(),
            newline(bytes@, 0) == newline(bytes@, i as int),
            skip == (match resumed {
                Some(mid) => mid,
                None => skipping,
            }),
            skip,
        decreases bytes@.len() - i,
    {
        if bytes[i] == 10 {
            return (i + 1, false);
        }
        i += 1;
    }
    (bytes.len(), !cfg!(feature = "mut_fragment_forgets"))
}

/// One part of an answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Piece {
    /// `len` bytes from offset `off`, of record `rec` of the block at index `block`.
    Data { block: usize, rec: usize, off: u64, len: u64 },
    /// The bytes `[from, to)` are not there.
    Gap { from: u64, to: u64 },
}

/// A read's answer.
pub struct Answer {
    pub pieces: Vec<Piece>,
    /// Where the pieces end.
    pub end: u64,
    /// The store could not be looked at past `end`: an error, not the end of the output.
    pub refused: bool,
}

pub open spec fn len_of(l: Look) -> int {
    match l {
        Look::Seen(n) => n as int,
        _ => 0,
    }
}

/// Whether a block's header says an offset the output has reached: where it begins, or where a gone one ended.
pub open spec fn placed(l: Look) -> bool {
    l is Seen || l is Gone
}

pub open spec fn place_of(l: Look) -> int {
    match l {
        Look::Seen(n) => n as int,
        Look::Gone(n) => n as int,
        _ => 0,
    }
}

/// The bytes of the first `n` records.
pub open spec fn sum(recs: Seq<Look>, n: int) -> int
    decreases n,
{
    if n <= 0 {
        0
    } else {
        sum(recs, n - 1) + len_of(recs[n - 1])
    }
}

/// The first `n` records of a block whose header says `o` all check, hold a byte each at least, and end at an
/// offset there is.
pub open spec fn good(recs: Seq<Look>, o: int, n: int) -> bool {
    n <= recs.len() && forall|j: int|
        0 <= j < n ==> (#[trigger] recs[j]) is Seen && len_of(recs[j]) >= 1 && o + sum(recs, j + 1) <= u64::MAX as int
}

/// Record `i` of block `b` is one a reader can trust: its header checks, and so does it and all before it.
pub open spec fn kept(blocks: Seq<Block>, b: int, i: int) -> bool {
    0 <= b < blocks.len() && blocks[b].head is Seen && 0 <= i && good(blocks[b].recs@, len_of(blocks[b].head), i + 1)
}

pub open spec fn rec_off(blocks: Seq<Block>, b: int, i: int) -> int {
    len_of(blocks[b].head) + sum(blocks[b].recs@, i)
}

pub open spec fn rec_end(blocks: Seq<Block>, b: int, i: int) -> int {
    len_of(blocks[b].head) + sum(blocks[b].recs@, i + 1)
}

/// The blocks that check do not overlap and are given oldest first.
pub open spec fn ordered(blocks: Seq<Block>) -> bool {
    &&& forall|a: int, b: int|
        #![trigger blocks[a], blocks[b]]
        0 <= a < b < blocks.len() && placed(blocks[a].head) && placed(blocks[b].head) ==> place_of(blocks[a].head)
            <= place_of(blocks[b].head)
    &&& forall|a: int, i: int, b: int|
        #![trigger kept(blocks, a, i), blocks[b]]
        kept(blocks, a, i) && a < b < blocks.len() && placed(blocks[b].head) ==> rec_end(blocks, a, i) <= place_of(
            blocks[b].head,
        )
}

pub open spec fn from_of(p: Piece) -> int {
    match p {
        Piece::Data { off, .. } => off as int,
        Piece::Gap { from, .. } => from as int,
    }
}

pub open spec fn to_of(p: Piece) -> int {
    match p {
        Piece::Data { off, len, .. } => off as int + len as int,
        Piece::Gap { to, .. } => to as int,
    }
}

/// L2: the pieces cover `[from, end)`, each beginning where the one before ended, none empty.
pub open spec fn tiles(ps: Seq<Piece>, from: int, end: int) -> bool {
    &&& ps.len() == 0 ==> end == from
    &&& ps.len() > 0 ==> from_of(ps[0]) == from && to_of(ps[ps.len() - 1]) == end
    &&& forall|j: int| 0 <= j < ps.len() ==> from_of(#[trigger] ps[j]) < to_of(ps[j])
    &&& forall|j: int| 0 < j < ps.len() ==> from_of(#[trigger] ps[j]) == to_of(ps[j - 1])
}

/// L3: a piece of data is inside a record that can be trusted, and ends where it does.
pub open spec fn sound(blocks: Seq<Block>, p: Piece) -> bool {
    match p {
        Piece::Data { block, rec, off, len } => kept(blocks, block as int, rec as int) && rec_off(
            blocks,
            block as int,
            rec as int,
        ) <= off && off + len == rec_end(blocks, block as int, rec as int),
        // A gap ends where a header that checks says output goes on.
        Piece::Gap { from, to } => exists|b: int|
            0 <= b < blocks.len() && placed((#[trigger] blocks[b]).head) && place_of(blocks[b].head) == to,
    }
}

/// A gap that covers no byte of a record that can be trusted.
pub open spec fn clear_of(blocks: Seq<Block>, p: Piece) -> bool {
    p is Gap ==> forall|b: int, i: int| #[trigger]
        kept(blocks, b, i) ==> rec_end(blocks, b, i) <= from_of(p) || to_of(p) <= rec_off(blocks, b, i)
}

/// Record `i` of block `b` is in the answer, to its end.
pub open spec fn given(blocks: Seq<Block>, ps: Seq<Piece>, b: int, i: int) -> bool {
    exists|j: int|
        0 <= j < ps.len() && (#[trigger] ps[j]) is Data && ps[j]->block == b && ps[j]->rec == i && to_of(ps[j])
            == rec_end(blocks, b, i)
}

/// Nothing of block `b` that a reader would trust the next of was left unlooked at.
pub open spec fn looked(blocks: Seq<Block>, b: int) -> bool {
    &&& !(blocks[b].head is Failed)
    &&& blocks[b].head is Seen ==> forall|i: int|
        0 <= i < blocks[b].recs@.len() && good(blocks[b].recs@, len_of(blocks[b].head), i) ==> !(
        #[trigger] blocks[b].recs@[i] is Failed)
}

pub open spec fn has_failed(blocks: Seq<Block>) -> bool {
    exists|b: int|
        0 <= b < blocks.len() && ((#[trigger] blocks[b]).head is Failed || exists|i: int|
            0 <= i < blocks[b].recs@.len() && #[trigger] blocks[b].recs@[i] is Failed)
}

proof fn lemma_sum_grows(recs: Seq<Look>, a: int, b: int)
    requires
        0 <= a <= b <= recs.len(),
    ensures
        sum(recs, a) <= sum(recs, b),
    decreases b - a,
{
    if a < b {
        lemma_sum_grows(recs, a, b - 1);
    }
}

// What a read holds true as it goes, each opaque so that one step's proof sees only what it needs.
/// The answer so far is `[from, pos)`.
#[verifier::opaque]
spec fn so_far(blocks: Seq<Block>, ps: Seq<Piece>, from: int, pos: int) -> bool {
    &&& from <= pos
    &&& tiles(ps, from, pos)
    &&& forall|j: int| 0 <= j < ps.len() ==> sound(blocks, #[trigger] ps[j])
    &&& ordered(blocks) ==> forall|j: int| 0 <= j < ps.len() ==> clear_of(blocks, #[trigger] ps[j])
}

/// Every trusted record before record `r` of block `b` that ends past `from` is in the answer.
#[verifier::opaque]
spec fn all_given(blocks: Seq<Block>, ps: Seq<Piece>, from: int, b: int, r: int) -> bool {
    ordered(blocks) ==> forall|c: int, i: int| #[trigger]
        kept(blocks, c, i) && (c < b || (c == b && i < r)) && rec_end(blocks, c, i) > from ==> given(blocks, ps, c, i)
}

/// The answer has not passed where any block from `b` on begins.
#[verifier::opaque]
spec fn not_past(blocks: Seq<Block>, from: int, pos: int, b: int) -> bool {
    ordered(blocks) ==> forall|c: int| #![trigger blocks[c]]
        b <= c < blocks.len() && placed(blocks[c].head) ==> pos <= place_of(blocks[c].head) || pos <= from
}

proof fn lemma_begin(blocks: Seq<Block>, from: int)
    ensures
        so_far(blocks, Seq::empty(), from, from),
        all_given(blocks, Seq::empty(), from, 0, 0),
        not_past(blocks, from, from, 0),
{
    reveal(so_far);
    reveal(all_given);
    reveal(not_past);
}

proof fn lemma_tiles_push(ps: Seq<Piece>, p: Piece, from: int, end: int)
    requires
        tiles(ps, from, end),
        from_of(p) == end,
        from_of(p) < to_of(p),
    ensures
        tiles(ps.push(p), from, to_of(p)),
{
    let qs = ps.push(p);
    assert forall|j: int| 0 <= j < qs.len() implies from_of(#[trigger] qs[j]) < to_of(qs[j]) by {
        if j < ps.len() {
            assert(qs[j] == ps[j]);
        }
    }
    assert forall|j: int| 0 < j < qs.len() implies from_of(#[trigger] qs[j]) == to_of(qs[j - 1]) by {
        assert(qs[j - 1] == ps[j - 1]);
        if j < ps.len() {
            assert(qs[j] == ps[j]);
        }
    }
    if ps.len() > 0 {
        assert(qs[0] == ps[0]);
    }
}

proof fn lemma_push_keeps(blocks: Seq<Block>, ps: Seq<Piece>, p: Piece, b: int, i: int)
    requires
        given(blocks, ps, b, i),
    ensures
        given(blocks, ps.push(p), b, i),
{
    let j = choose|j: int|
        0 <= j < ps.len() && (#[trigger] ps[j]) is Data && ps[j]->block == b && ps[j]->rec == i && to_of(ps[j])
            == rec_end(blocks, b, i);
    assert(ps.push(p)[j] == ps[j]);
}

proof fn lemma_ends(ps: Seq<Piece>, from: int, end: int, j: int)
    requires
        tiles(ps, from, end),
        0 <= j < ps.len(),
    ensures
        to_of(ps[j]) <= end,
    decreases ps.len() - j,
{
    if j + 1 < ps.len() {
        lemma_ends(ps, from, end, j + 1);
        assert(from_of(ps[j + 1]) == to_of(ps[j]));
    }
}

/// A segment that is gone holds nothing to give.
proof fn lemma_passed(blocks: Seq<Block>, ps: Seq<Piece>, from: int, b: int)
    requires
        0 <= b < blocks.len(),
        blocks[b].head is Gone,
        all_given(blocks, ps, from, b, 0),
    ensures
        all_given(blocks, ps, from, b + 1, 0),
{
    reveal(all_given);
    assert forall|c: int, i: int| #[trigger] kept(blocks, c, i) && c == b implies false by {}
}

/// A block whose header does not check holds nothing a reader can trust.
proof fn lemma_no_block(blocks: Seq<Block>, ps: Seq<Piece>, from: int, pos: int, b: int)
    requires
        0 <= b < blocks.len(),
        !(blocks[b].head is Seen),
        all_given(blocks, ps, from, b, 0),
        not_past(blocks, from, pos, b),
    ensures
        all_given(blocks, ps, from, b + 1, 0),
        not_past(blocks, from, pos, b + 1),
{
    reveal(all_given);
    reveal(not_past);
    assert forall|c: int, i: int| #[trigger] kept(blocks, c, i) && c == b implies false by {}
}

/// A header that says the output goes on past `pos`: a gap up to it.
proof fn lemma_gap(blocks: Seq<Block>, ps: Seq<Piece>, from: int, pos: int, b: int, o: u64)
    requires
        0 <= b < blocks.len(),
        placed(blocks[b].head),
        place_of(blocks[b].head) == o,
        0 <= pos < o,
        so_far(blocks, ps, from, pos),
        all_given(blocks, ps, from, b, 0),
    ensures
        so_far(blocks, ps.push(Piece::Gap { from: pos as u64, to: o }), from, o as int),
        all_given(blocks, ps.push(Piece::Gap { from: pos as u64, to: o }), from, b, 0),
{
    reveal(so_far);
    reveal(all_given);
    let gap = Piece::Gap { from: pos as u64, to: o };
    let qs = ps.push(gap);
    lemma_tiles_push(ps, gap, from, pos);
    assert forall|j: int| 0 <= j < qs.len() implies sound(blocks, #[trigger] qs[j]) by {
        if j < ps.len() {
            assert(qs[j] == ps[j]);
        } else {
            assert(placed(blocks[b].head) && place_of(blocks[b].head) == o);
        }
    }
    if ordered(blocks) {
        assert forall|c: int, i: int| #[trigger] kept(blocks, c, i) implies rec_end(blocks, c, i) <= pos || o
            <= rec_off(blocks, c, i) by {
            lemma_sum_grows(blocks[c].recs@, 0, i);
            if c < b {
                if rec_end(blocks, c, i) > from {
                    assert(given(blocks, ps, c, i));
                    let j = choose|j: int|
                        0 <= j < ps.len() && (#[trigger] ps[j]) is Data && ps[j]->block == c && ps[j]->rec == i
                            && to_of(ps[j]) == rec_end(blocks, c, i);
                    lemma_ends(ps, from, pos, j);
                }
            } else if c > b {
                assert(placed(blocks[b].head) && placed(blocks[c].head));
            }
        }
        assert forall|j: int| 0 <= j < qs.len() implies clear_of(blocks, #[trigger] qs[j]) by {
            if j < ps.len() {
                assert(qs[j] == ps[j]);
            }
        }
        assert forall|c: int, i: int| #[trigger]
            kept(blocks, c, i) && c < b && rec_end(blocks, c, i) > from implies given(blocks, qs, c, i) by {
            lemma_push_keeps(blocks, ps, gap, c, i);
        }
    }
}

/// Entering block `b` at its header: the answer has not passed its first record, nor any later block.
proof fn lemma_enter(blocks: Seq<Block>, from: int, pos: int, b: int, o: u64)
    requires
        0 <= b < blocks.len(),
        placed(blocks[b].head),
        place_of(blocks[b].head) == o,
        not_past(blocks, from, pos, b),
    ensures
        ordered(blocks) ==> (if pos > o { pos } else { o as int }) <= o || (if pos > o { pos } else { o as int })
            <= from,
        not_past(blocks, from, if pos > o { pos } else { o as int }, b + 1),
{
    reveal(not_past);
    if ordered(blocks) {
        assert(placed(blocks[b].head));
    }
}

/// Record `r` of block `b` reaches past where the answer is: the rest of it is given.
proof fn lemma_data(blocks: Seq<Block>, ps: Seq<Piece>, from: int, pos: u64, b: usize, r: usize, end: u64)
    requires
        kept(blocks, b as int, r as int),
        rec_off(blocks, b as int, r as int) <= pos < end,
        end == rec_end(blocks, b as int, r as int),
        so_far(blocks, ps, from, pos as int),
        all_given(blocks, ps, from, b as int, r as int),
    ensures
        ({
            let data = Piece::Data { block: b, rec: r, off: pos, len: (end - pos) as u64 };
            &&& so_far(blocks, ps.push(data), from, end as int)
            &&& all_given(blocks, ps.push(data), from, b as int, r + 1)
        }),
        not_past(blocks, from, end as int, b + 1),
{
    reveal(so_far);
    reveal(all_given);
    reveal(not_past);
    let data = Piece::Data { block: b, rec: r, off: pos, len: (end - pos) as u64 };
    let qs = ps.push(data);
    lemma_tiles_push(ps, data, from, pos as int);
    assert forall|j: int| 0 <= j < qs.len() implies sound(blocks, #[trigger] qs[j]) by {
        if j < ps.len() {
            assert(qs[j] == ps[j]);
        }
    }
    if ordered(blocks) {
        assert forall|j: int| 0 <= j < qs.len() implies clear_of(blocks, #[trigger] qs[j]) by {
            if j < ps.len() {
                assert(qs[j] == ps[j]);
            }
        }
        assert forall|c: int, i: int| #[trigger]
            kept(blocks, c, i) && (c < b || (c == b && i < r + 1)) && rec_end(blocks, c, i) > from implies given(
            blocks,
            qs,
            c,
            i,
        ) by {
            if c == b && i == r {
                assert(qs[ps.len() as int] == data);
            } else {
                lemma_push_keeps(blocks, ps, data, c, i);
            }
        }
        assert forall|c: int| #![trigger blocks[c]]
            b + 1 <= c < blocks.len() && placed(blocks[c].head) implies end <= place_of(blocks[c].head) by {
            assert(kept(blocks, b as int, r as int));
        }
    }
}

/// Record `r` of block `b` ends where the answer already is, or before: it was before `from`.
proof fn lemma_behind(blocks: Seq<Block>, ps: Seq<Piece>, from: int, pos: int, b: int, r: int)
    requires
        kept(blocks, b, r),
        rec_end(blocks, b, r) <= pos,
        ordered(blocks) ==> pos <= rec_off(blocks, b, r) || pos <= from,
        all_given(blocks, ps, from, b, r),
    ensures
        all_given(blocks, ps, from, b, r + 1),
{
    reveal(all_given);
    assert(good(blocks[b].recs@, len_of(blocks[b].head), r + 1));
    assert(blocks[b].recs@[r] is Seen && len_of(blocks[b].recs@[r]) >= 1);
}

/// No record from `r` on can be trusted: the block is done.
proof fn lemma_block_done(blocks: Seq<Block>, ps: Seq<Piece>, from: int, b: int, r: int)
    requires
        0 <= r,
        forall|i: int| i >= r ==> !#[trigger] kept(blocks, b, i),
        all_given(blocks, ps, from, b, r),
    ensures
        all_given(blocks, ps, from, b + 1, 0),
{
    reveal(all_given);
}

proof fn lemma_not_good(recs: Seq<Look>, o: int, r: int)
    requires
        0 <= r,
        r < recs.len() ==> !(recs[r] is Seen && len_of(recs[r]) >= 1 && o + sum(recs, r + 1) <= u64::MAX as int),
    ensures
        forall|i: int| i >= r ==> !#[trigger] good(recs, o, i + 1),
{
    assert forall|i: int| i >= r implies !#[trigger] good(recs, o, i + 1) by {
        if good(recs, o, i + 1) {
            assert(recs[r] is Seen);
        }
    }
}

/// The records of block `b`, from `pos`: where the answer now ends, and whether one could not be looked at.
// `from` is only what the proof speaks of.
#[allow(unused_variables)]
fn records(blocks: &Vec<Block>, b: usize, o: u64, from: u64, start: u64, ps: &mut Vec<Piece>) -> (r: (u64, bool))
    requires
        b < blocks@.len(),
        blocks@[b as int].head == Look::Seen(o),
        o <= start,
        ordered(blocks@) ==> start <= o || start <= from,
        so_far(blocks@, old(ps)@, from as int, start as int),
        all_given(blocks@, old(ps)@, from as int, b as int, 0),
        not_past(blocks@, from as int, start as int, b + 1),
    ensures
        so_far(blocks@, final(ps)@, from as int, r.0 as int),
        r.0 >= start,
        r.1 ==> has_failed(blocks@),
        !r.1 ==> all_given(blocks@, final(ps)@, from as int, b + 1, 0),
        !r.1 ==> not_past(blocks@, from as int, r.0 as int, b + 1),
        !r.1 ==> looked(blocks@, b as int),
{
    let block = &blocks[b];
    let ghost recs = blocks@[b as int].recs@;
    let mut pos = start;
    let mut at = o;
    let mut r: usize = 0;
    while r < block.recs.len()
        invariant
            b < blocks@.len(),
            block == &blocks@[b as int],
            recs == blocks@[b as int].recs@,
            blocks@[b as int].head == Look::Seen(o),
            r <= recs.len(),
            good(recs, o as int, r as int),
            at == o + sum(recs, r as int),
            at <= pos,
            ordered(blocks@) ==> pos <= at || pos <= from,
            so_far(blocks@, ps@, from as int, pos as int),
            start <= pos,
            all_given(blocks@, ps@, from as int, b as int, r as int),
            not_past(blocks@, from as int, pos as int, b + 1),
        ensures
            r < recs.len() ==> !(recs[r as int] is Seen && len_of(recs[r as int]) >= 1 && o + sum(recs, r + 1)
                <= u64::MAX as int),
            r < recs.len() ==> !(recs[r as int] is Failed),
        decreases recs.len() - r,
    {
        let len = match block.recs[r] {
            Look::Failed => {
                if cfg!(feature = "mut_failed_is_nothing") {
                    break;
                }
                assert(blocks@[b as int].recs@[r as int] is Failed);
                return (pos, true);
            },
            Look::Gone(_) => break,
            Look::Nothing => {
                if cfg!(feature = "mut_takes_unchecked") {
                    1
                } else {
                    break;
                }
            },
            Look::Seen(len) => len,
        };
        if len == 0 || len > u64::MAX - at {
            proof {
                assert(sum(recs, r + 1) == sum(recs, r as int) + len_of(recs[r as int]));
            }
            break;
        }
        let end = at + len;
        proof {
            assert(sum(recs, r + 1) == sum(recs, r as int) + len_of(recs[r as int]));
            assert(good(recs, o as int, r + 1));
            assert(kept(blocks@, b as int, r as int));
        }
        if end > pos {
            let data = Piece::Data { block: b, rec: r, off: pos, len: end - pos };
            proof {
                // The record begins at or before where the answer is.
                assert(rec_off(blocks@, b as int, r as int) == at);
                lemma_data(blocks@, ps@, from as int, pos, b, r, end);
            }
            ps.push(data);
            pos = end;
        } else {
            proof {
                lemma_behind(blocks@, ps@, from as int, pos as int, b as int, r as int);
            }
        }
        at = end;
        r += 1;
    }
    proof {
        lemma_not_good(recs, o as int, r as int);
        assert forall|i: int| i >= r implies !#[trigger] kept(blocks@, b as int, i) by {
            assert(!good(recs, o as int, i + 1));
        }
        lemma_block_done(blocks@, ps@, from as int, b as int, r as int);
        assert forall|i: int| 0 <= i < recs.len() && good(recs, o as int, i) implies !(#[trigger] recs[i] is Failed) by {
            if i > r {
                assert(recs[r as int] is Seen && len_of(recs[r as int]) >= 1);
                assert(good(recs, o as int, r + 1)) by {
                    lemma_sum_grows(recs, r + 1, i);
                    assert(recs[i - 1] is Seen);
                }
            }
        }
    }
    (pos, false)
}

/// L7: [`read`] of what was listed, or a refusal that gives nothing and claims no end.
pub fn read_log(listed: &Listed, from: u64) -> (a: Answer)
    ensures
        tiles(a.pieces@, from as int, a.end as int),
        listed matches Listed::Failed ==> a.refused && a.pieces@.len() == 0 && a.end == from,
        // L12: the place is kept, and the answer says it is an error.
        listed matches Listed::Outrun ==> a.refused && a.pieces@.len() == 0 && a.end == from,
        listed matches Listed::Seen(blocks) ==> {
            &&& forall|j: int| 0 <= j < a.pieces@.len() ==> sound(blocks@, #[trigger] a.pieces@[j])
            &&& a.refused ==> has_failed(blocks@)
            &&& !a.refused ==> forall|b: int| 0 <= b < blocks@.len() ==> #[trigger] looked(blocks@, b)
            &&& ordered(blocks@) ==> forall|j: int|
                0 <= j < a.pieces@.len() ==> clear_of(blocks@, #[trigger] a.pieces@[j])
            &&& !a.refused && ordered(blocks@) ==> forall|b: int, i: int| #[trigger]
                kept(blocks@, b, i) && rec_end(blocks@, b, i) > from ==> given(blocks@, a.pieces@, b, i)
            &&& !a.refused ==> forall|b: int| 0 <= b < blocks@.len() && placed((#[trigger] blocks@[b]).head)
                ==> place_of(blocks@[b].head) <= a.end
        },
{
    match listed {
        Listed::Seen(blocks) => read(blocks, from),
        Listed::Failed => Answer {
            pieces: Vec::new(),
            end: from,
            refused: !cfg!(feature = "mut_failed_is_nothing"),
        },
        Listed::Outrun => Answer {
            pieces: Vec::new(),
            end: from,
            refused: !cfg!(feature = "mut_outrun_is_nothing"),
        },
    }
}

/// The bytes of records that follow others, as one run.
pub proof fn lemma_sum_concat(a: Seq<Look>, b: Seq<Look>, i: int)
    requires
        0 <= i <= b.len(),
    ensures
        sum(a + b, a.len() + i) == sum(a, a.len() as int) + sum(b, i),
    decreases i,
{
    if i > 0 {
        lemma_sum_concat(a, b, i - 1);
        assert((a + b)[a.len() + i - 1] == b[i - 1]);
    } else {
        assert forall|n: int| 0 <= n <= a.len() implies #[trigger] sum(a + b, n) == sum(a, n) by {
            lemma_sum_prefix(a, b, n);
        }
    }
}

proof fn lemma_sum_prefix(a: Seq<Look>, b: Seq<Look>, n: int)
    requires
        0 <= n <= a.len(),
    ensures
        sum(a + b, n) == sum(a, n),
    decreases n,
{
    if n > 0 {
        lemma_sum_prefix(a, b, n - 1);
        assert((a + b)[n - 1] == a[n - 1]);
    }
}

/// L10: the head of a segment's next slice, when its records are fed to [`read`] a slice at a time: where this slice's
/// records end. **Not** the answer's end, which stands at `from` while the reader is still behind it. `Nothing`: a
/// record of this slice does not check, and the segment is done.
pub fn next_head(head: u64, recs: &Vec<Look>) -> (r: Look)
    ensures
        good(recs@, head as int, recs@.len() as int) <==> r is Seen,
        r matches Look::Seen(o) ==> o == head + sum(recs@, recs@.len() as int),
        !(r is Seen) ==> r == Look::Nothing,
{
    let mut at = head;
    let mut i: usize = 0;
    while i < recs.len()
        invariant
            i <= recs@.len(),
            good(recs@, head as int, i as int),
            at == head + sum(recs@, i as int),
        decreases recs@.len() - i,
    {
        proof {
            assert(sum(recs@, i + 1) == sum(recs@, i as int) + len_of(recs@[i as int]));
        }
        let len = match recs[i] {
            Look::Seen(len) => len,
            _ => {
                assert(!good(recs@, head as int, recs@.len() as int)) by {
                    assert(!(recs@[i as int] is Seen));
                }
                return Look::Nothing;
            },
        };
        if len == 0 || len > u64::MAX - at {
            proof {
                if good(recs@, head as int, recs@.len() as int) {
                    assert(recs@[i as int] is Seen);
                    lemma_sum_grows(recs@, i + 1, recs@.len() as int);
                }
            }
            return Look::Nothing;
        }
        at += if cfg!(feature = "mut_slice_forgets") { 0 } else { len };
        i += 1;
    }
    Look::Seen(at)
}

/// L2 to L5: what a reader takes of `blocks` (those it looked at, oldest first) from offset `from`. One pass, with
/// no retry: a reader the writer overtook finds blocks that no longer check, and is told a gap up to the next one
/// that does. What does not check after the last block that does is the end, for now.
pub fn read(blocks: &Vec<Block>, from: u64) -> (a: Answer)
    ensures
        tiles(a.pieces@, from as int, a.end as int),
        forall|j: int| 0 <= j < a.pieces@.len() ==> sound(blocks@, #[trigger] a.pieces@[j]),
        a.refused ==> has_failed(blocks@),
        !a.refused ==> forall|b: int| 0 <= b < blocks@.len() ==> #[trigger] looked(blocks@, b),
        ordered(blocks@) ==> forall|j: int| 0 <= j < a.pieces@.len() ==> clear_of(blocks@, #[trigger] a.pieces@[j]),
        !a.refused && ordered(blocks@) ==> forall|b: int, i: int| #[trigger]
            kept(blocks@, b, i) && rec_end(blocks@, b, i) > from ==> given(blocks@, a.pieces@, b, i),
        // L8, what a reader's progress rests on: the answer ends at or past every record that checks. One record
        // past `from` that the reader could open is enough to move it.
        !a.refused && ordered(blocks@) ==> forall|b: int, i: int| #[trigger]
            kept(blocks@, b, i) ==> rec_end(blocks@, b, i) <= a.end,
        // L9, the ranking, with no assumption about the writer: the answer ends at or past every offset a header
        // says, or a gone segment ended at. So a read that knows of anything past `from` ends past `from`, in bytes
        // or in a gap that says so.
        !a.refused ==> forall|b: int| 0 <= b < blocks@.len() && placed((#[trigger] blocks@[b]).head) ==> place_of(
            blocks@[b].head,
        ) <= a.end,
        from <= a.end,
{
    let mut ps: Vec<Piece> = Vec::new();
    let mut pos = from;
    let mut b: usize = 0;
    let mut refused = false;
    proof {
        lemma_begin(blocks@, from as int);
        assert(ps@ =~= Seq::<Piece>::empty());
    }
    while b < blocks.len() && !refused
        invariant
            b <= blocks@.len(),
            so_far(blocks@, ps@, from as int, pos as int),
            refused ==> has_failed(blocks@),
            !refused ==> all_given(blocks@, ps@, from as int, b as int, 0),
            !refused ==> not_past(blocks@, from as int, pos as int, b as int),
            !refused ==> forall|c: int| 0 <= c < b ==> #[trigger] looked(blocks@, c),
            !refused ==> forall|c: int| 0 <= c < b && placed((#[trigger] blocks@[c]).head) ==> place_of(blocks@[c].head)
                <= pos,
            from <= pos,
        decreases blocks@.len() - b,
    {
        match blocks[b].head {
            Look::Failed => {
                if cfg!(feature = "mut_failed_is_nothing") {
                    proof {
                        lemma_no_block(blocks@, ps@, from as int, pos as int, b as int);
                    }
                } else {
                    assert(blocks@[b as int].head is Failed);
                    refused = true;
                }
            },
            Look::Nothing => {
                proof {
                    lemma_no_block(blocks@, ps@, from as int, pos as int, b as int);
                }
            },
            Look::Gone(to) => {
                if cfg!(feature = "mut_gone_is_nothing") {
                    proof {
                        lemma_no_block(blocks@, ps@, from as int, pos as int, b as int);
                    }
                } else {
                    let ghost entered = pos as int;
                    proof {
                        lemma_enter(blocks@, from as int, entered, b as int, to);
                        reveal(so_far);
                    }
                    if to > pos {
                        if !cfg!(feature = "mut_gap_silent") {
                            proof {
                                lemma_gap(blocks@, ps@, from as int, pos as int, b as int, to);
                            }
                            ps.push(Piece::Gap { from: pos, to });
                        }
                        pos = to;
                    }
                    proof {
                        lemma_passed(blocks@, ps@, from as int, b as int);
                    }
                }
            },
            Look::Seen(o) => {
                proof {
                    lemma_enter(blocks@, from as int, pos as int, b as int, o);
                    reveal(so_far);
                }
                if o > pos {
                    if !cfg!(feature = "mut_gap_silent") {
                        proof {
                            lemma_gap(blocks@, ps@, from as int, pos as int, b as int, o);
                        }
                        ps.push(Piece::Gap { from: pos, to: o });
                    }
                    pos = o;
                }
                let (end, failed) = records(blocks, b, o, from, pos, &mut ps);
                pos = end;
                refused = failed;
            },
        }
        b += 1;
    }
    proof {
        reveal(so_far);
        reveal(all_given);
        if !refused && ordered(blocks@) {
            assert forall|c: int, i: int| #[trigger] kept(blocks@, c, i) implies rec_end(blocks@, c, i) <= pos by {
                if rec_end(blocks@, c, i) > from {
                    assert(given(blocks@, ps@, c, i));
                    let j = choose|j: int|
                        0 <= j < ps@.len() && (#[trigger] ps@[j]) is Data && ps@[j]->block == c && ps@[j]->rec == i
                            && to_of(ps@[j]) == rec_end(blocks@, c, i);
                    lemma_ends(ps@, from as int, pos as int, j);
                }
            }
        }
    }
    Answer { pieces: ps, end: pos, refused }
}

// ---------------------------------------------------------------------------------------------
// The writer's side of the assumption: a log as written, and what an honest look at it gives.
// ---------------------------------------------------------------------------------------------

/// What the writer wrote: each block's record lengths, block `k` at index `k`.
pub open spec fn block_start(log: Seq<Seq<u64>>, k: int) -> int
    decreases k,
{
    if k <= 0 {
        0
    } else {
        block_start(log, k - 1) + total(log[k - 1], log[k - 1].len() as int)
    }
}

pub open spec fn total(lens: Seq<u64>, n: int) -> int
    decreases n,
{
    if n <= 0 {
        0
    } else {
        total(lens, n - 1) + lens[n - 1] as int
    }
}

/// The one assumption (the checksum): what checks as block `k`'s header or as its next record is what was written.
pub open spec fn honest(log: Seq<Seq<u64>>, blocks: Seq<Block>, ks: Seq<int>) -> bool {
    &&& ks.len() == blocks.len()
    &&& forall|b: int| 0 <= b < ks.len() ==> 0 <= #[trigger] ks[b] < log.len()
    &&& forall|a: int, b: int| 0 <= a < b < ks.len() ==> #[trigger] ks[a] < #[trigger] ks[b]
    &&& forall|b: int|
        0 <= b < blocks.len() && (#[trigger] blocks[b]).head is Seen ==> len_of(blocks[b].head) == block_start(
            log,
            ks[b],
        )
    &&& forall|b: int|
        0 <= b < blocks.len() && (#[trigger] blocks[b]).head is Gone ==> place_of(blocks[b].head) == block_start(
            log,
            ks[b] + 1,
        )
    &&& forall|b: int, i: int| #[trigger]
        kept(blocks, b, i) ==> i < log[ks[b]].len() && len_of(blocks[b].recs@[i]) == log[ks[b]][i] as int
}

proof fn lemma_total_grows(lens: Seq<u64>, a: int, b: int)
    requires
        0 <= a <= b <= lens.len(),
    ensures
        total(lens, a) <= total(lens, b),
    decreases b - a,
{
    if a < b {
        lemma_total_grows(lens, a, b - 1);
    }
}

proof fn lemma_starts_grow(log: Seq<Seq<u64>>, a: int, b: int)
    requires
        0 <= a < b <= log.len(),
    ensures
        block_start(log, a) + total(log[a], log[a].len() as int) <= block_start(log, b),
    decreases b - a,
{
    if a + 1 < b {
        lemma_starts_grow(log, a, b - 1);
        lemma_total_grows(log[b - 1], 0, log[b - 1].len() as int);
    }
}

proof fn lemma_same_sum(log: Seq<Seq<u64>>, blocks: Seq<Block>, ks: Seq<int>, b: int, n: int)
    requires
        honest(log, blocks, ks),
        0 <= n,
        n == 0 || kept(blocks, b, n - 1),
        0 <= b < blocks.len(),
    ensures
        n <= log[ks[b]].len(),
        sum(blocks[b].recs@, n) == total(log[ks[b]], n),
    decreases n,
{
    assert(0 <= ks[b] < log.len());
    if n > 0 {
        if n > 1 {
            assert(kept(blocks, b, n - 2));
        }
        lemma_same_sum(log, blocks, ks, b, n - 1);
        assert(kept(blocks, b, n - 1));
    }
}

/// L6: an honest look at a log is [`ordered`], and what can be trusted in it is what was written, where it was
/// written. With [`read`]'s ensures: the bytes given are the bytes written, at their offsets, a gap covers none
/// that checks, and every one that checks is given.
pub proof fn lemma_honest(log: Seq<Seq<u64>>, blocks: Seq<Block>, ks: Seq<int>)
    requires
        honest(log, blocks, ks),
    ensures
        ordered(blocks),
        forall|b: int, i: int| #[trigger]
            kept(blocks, b, i) ==> rec_off(blocks, b, i) == block_start(log, ks[b]) + total(log[ks[b]], i)
                && rec_end(blocks, b, i) == block_start(log, ks[b]) + total(log[ks[b]], i + 1),
{
    assert forall|b: int, i: int| #[trigger] kept(blocks, b, i) implies rec_off(blocks, b, i) == block_start(log, ks[b])
        + total(log[ks[b]], i) && rec_end(blocks, b, i) == block_start(log, ks[b]) + total(log[ks[b]], i + 1) by {
        if i > 0 {
            assert(kept(blocks, b, i - 1));
        }
        lemma_same_sum(log, blocks, ks, b, i);
        lemma_same_sum(log, blocks, ks, b, i + 1);
        assert(blocks[b].head is Seen);
    }
    assert forall|a: int, c: int|
        #![trigger blocks[a], blocks[c]]
        0 <= a < c < blocks.len() && placed(blocks[a].head) && placed(blocks[c].head) implies place_of(blocks[a].head)
        <= place_of(blocks[c].head) by {
        assert(ks[a] < ks[c]);
        assert(0 <= ks[a] && ks[c] < log.len());
        lemma_starts_grow(log, ks[a], ks[c]);
        lemma_total_grows(log[ks[a]], 0, log[ks[a]].len() as int);
        lemma_total_grows(log[ks[c]], 0, log[ks[c]].len() as int);
    }
    assert forall|a: int, i: int, c: int|
        #![trigger kept(blocks, a, i), blocks[c]]
        kept(blocks, a, i) && a < c < blocks.len() && placed(blocks[c].head) implies rec_end(blocks, a, i) <= place_of(
        blocks[c].head,
    ) by {
        lemma_total_grows(log[ks[c]], 0, log[ks[c]].len() as int);
        lemma_same_sum(log, blocks, ks, a, i + 1);
        assert(ks[a] < ks[c]);
        assert(0 <= ks[a] && ks[c] < log.len());
        lemma_total_grows(log[ks[a]], i + 1, log[ks[a]].len() as int);
        lemma_starts_grow(log, ks[a], ks[c]);
    }
}

// ---------------------------------------------------------------------------------------------
// The writer.
// ---------------------------------------------------------------------------------------------

/// L1: how many of the oldest kept blocks go before a new one is written. `starts`: the text offset of each kept
/// block, oldest first; `end`: the bytes written. A block goes while what follows it still holds `retain` bytes of
/// text, or while more than `cap` blocks would be held: a stated loss, for output whose records cost more than the
/// text they frame. The newest block stays.
pub fn retire(starts: &Vec<u64>, end: u64, retain: u64, cap: usize) -> (n: usize)
    requires
        starts@.len() > 0,
        cap > 0,
        forall|a: int, b: int| 0 <= a <= b < starts@.len() ==> #[trigger] starts@[a] <= #[trigger] starts@[b],
        starts@[starts@.len() - 1] <= end,
    ensures
        n < starts@.len(),
        starts@.len() - n <= cap,
        // Never under the limit, unless the cap is what took it.
        n > 0 ==> end - starts@[n as int] >= retain || starts@.len() - (n - 1) > cap,
        // All that can go, goes: called after every record, what is held is under the limit and one segment.
        n + 1 < starts@.len() ==> end - starts@[n + 1] < retain,
{
    let mut n: usize = 0;
    while n + 1 < starts.len()
        invariant
            n < starts@.len(),
            cap > 0,
            forall|a: int, b: int| 0 <= a <= b < starts@.len() ==> #[trigger] starts@[a] <= #[trigger] starts@[b],
            starts@[starts@.len() - 1] <= end,
            n > 0 ==> end - starts@[n as int] >= retain || starts@.len() - (n - 1) > cap,
        ensures
            n < starts@.len(),
            n > 0 ==> end - starts@[n as int] >= retain || starts@.len() - (n - 1) > cap,
            n + 1 < starts@.len() ==> starts@.len() - n <= cap && end - starts@[n + 1] < retain,
        decreases starts@.len() - n,
    {
        assert(starts@[n as int] <= starts@[starts@.len() - 1]);
        assert(starts@[n + 1] <= starts@[starts@.len() - 1]);
        let under = cfg!(feature = "mut_retire_under_floor") && end - starts[n] > retain;
        if !(starts.len() - n > cap || end - starts[n + 1] >= retain || under) {
            break;
        }
        n += 1;
    }
    n
}

} // verus!
