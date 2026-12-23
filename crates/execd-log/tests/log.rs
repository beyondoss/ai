//! The kernel's decisions, each red under the `mut_*` feature that removes its guard.
use execd_log::{
    Answer, Block, LISTINGS, Listed, Look, Piece, fragment, list_again, next_head, read, read_log,
    retire,
};

fn block(head: Look, recs: &[Look]) -> Block {
    Block {
        head,
        recs: recs.to_vec(),
    }
}

fn data(block: usize, rec: usize, off: u64, len: u64) -> Piece {
    Piece::Data {
        block,
        rec,
        off,
        len,
    }
}

use Look::{Failed, Gone, Nothing, Seen};

fn answered(blocks: Vec<Block>, from: u64) -> (Vec<Piece>, u64, bool) {
    let Answer {
        pieces,
        end,
        refused,
    } = read(&blocks, from);
    (pieces, end, refused)
}

#[test]
fn what_does_not_check_is_not_taken_and_the_next_block_that_does_says_the_gap() {
    let blocks = vec![
        block(Seen(0), &[Seen(10), Nothing, Seen(10)]),
        block(Nothing, &[]),
        block(Seen(50), &[Seen(5)]),
    ];
    let gap = Piece::Gap { from: 10, to: 50 };
    assert_eq!(
        answered(blocks, 0),
        (vec![data(0, 0, 0, 10), gap, data(2, 0, 50, 5)], 55, false)
    );
}

#[test]
fn a_read_from_inside_a_record_gives_its_rest() {
    let blocks = vec![block(Seen(100), &[Seen(10), Seen(10)])];
    assert_eq!(
        answered(blocks, 105),
        (vec![data(0, 0, 105, 5), data(0, 1, 110, 10)], 120, false)
    );
}

#[test]
fn what_could_not_be_looked_at_refuses_the_answer_there() {
    let blocks = vec![
        block(Seen(0), &[Seen(10), Failed]),
        block(Seen(20), &[Seen(1)]),
    ];
    assert_eq!(answered(blocks, 0), (vec![data(0, 0, 0, 10)], 10, true));
    let blocks = vec![block(Failed, &[]), block(Seen(20), &[Seen(1)])];
    assert_eq!(answered(blocks, 0), (vec![], 0, true));
}

#[test]
fn retention_never_goes_under_the_limit_but_for_the_cap() {
    let starts = vec![0, 100, 200, 300];
    // 250 bytes asked: what follows block 1 holds 250, what follows block 2 holds 150.
    assert_eq!(retire(&starts, 350, 250, 16), 1);
    // Dropping block 1 too would leave 150 bytes of the 200 asked.
    assert_eq!(retire(&starts, 350, 200, 16), 1);
    assert_eq!(retire(&starts, 350, 350, 16), 0);
    assert_eq!(retire(&starts, 350, 1000, 2), 2);
    assert_eq!(retire(&starts, 350, 0, 16), 3);
}

#[test]
fn segments_that_are_gone_say_the_gap_with_no_header_left_to_read() {
    let blocks = vec![block(Gone(64), &[]), block(Gone(128), &[])];
    let gap = |from, to| Piece::Gap { from, to };
    assert_eq!(
        answered(blocks, 10),
        (vec![gap(10, 64), gap(64, 128)], 128, false)
    );
}

#[test]
fn a_slice_begins_where_the_records_before_it_end_not_where_the_answer_does() {
    // Read from 15: the first slice, records 0..10, gives nothing and leaves the answer at 15.
    let first = vec![Seen(10)];
    assert_eq!(
        answered(vec![block(Seen(0), &first)], 15),
        (vec![], 15, false)
    );
    assert_eq!(next_head(0, &first), Seen(10));
    assert_eq!(
        answered(vec![block(Seen(10), &[Seen(10)])], 15),
        (vec![data(0, 0, 15, 5)], 20, false)
    );
    assert_eq!(next_head(10, &vec![Seen(1), Nothing]), Nothing);
}

#[test]
fn an_ended_job_whose_newest_segment_is_damaged_says_the_gap_to_its_saved_end() {
    let blocks = vec![block(Seen(0), &[Seen(10), Nothing]), block(Gone(30), &[])];
    assert_eq!(
        answered(blocks, 0),
        (
            vec![data(0, 0, 0, 10), Piece::Gap { from: 10, to: 30 }],
            30,
            false
        )
    );
}

#[test]
fn a_reader_the_writer_outran_is_refused_and_keeps_its_place() {
    assert!(list_again(1, LISTINGS) && list_again(2, LISTINGS));
    assert!(!list_again(LISTINGS, LISTINGS));
    let a = read_log(&Listed::Outrun, 7);
    assert_eq!((a.pieces, a.end, a.refused), (vec![], 7, true));
}

#[test]
fn after_a_gap_the_rest_of_the_lost_line_is_dropped_through_its_newline() {
    assert_eq!(fragment(Some(false), false, b"whole\n"), (0, false));
    assert_eq!(fragment(Some(true), false, b"tail\nnext\n"), (5, false));
    // No newline yet: the next bytes of the stream are of that line too.
    assert_eq!(fragment(Some(true), false, b"ta"), (2, true));
    assert_eq!(fragment(None, true, b"il\nx"), (3, false));
    assert_eq!(fragment(None, false, b"il\n"), (0, false));
    // A second gap says again, whatever was being skipped.
    assert_eq!(fragment(Some(false), true, b"x\n"), (0, false));
}

/// The newest listed, gone, lists again. A number missing below it is stepped past only while the newest listed
/// still says nothing: else the writer deleted it.
#[test]
fn a_number_missing_below_the_newest_listed_is_stepped_past() {
    use execd_log::{Newest, Step, newest_step, past_hole};
    assert_eq!(newest_step(5, 2, 5, Newest::Absent), Step::ListAgain);
    assert_eq!(newest_step(4, 2, 5, Newest::Absent), Step::AskTop);
    assert_eq!(past_hole(4, 2, Newest::Silent), Step::Below);
    assert_eq!(past_hole(2, 2, Newest::Silent), Step::Nothing);
    assert_eq!(past_hole(4, 2, Newest::Says), Step::ListAgain);
    assert_eq!(past_hole(4, 2, Newest::Absent), Step::ListAgain);
    assert_eq!(newest_step(5, 2, 5, Newest::Silent), Step::Below);
    assert_eq!(newest_step(2, 2, 5, Newest::Silent), Step::Nothing);
    assert_eq!(newest_step(3, 2, 5, Newest::Says), Step::Take);
    assert_eq!(newest_step(3, 2, 5, Newest::Failed), Step::Take);
}
