//! The kernel's decisions, each red under the `mut_*` feature that removes its guard.
use execd_log::{Answer, Block, DELTA_END, Look, Piece, read, retire, roll};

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

use Look::{Failed, Nothing, Seen};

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
fn a_segment_is_finished_when_full_or_too_old_to_say_the_time() {
    assert!(roll(None, 100, 5));
    assert!(!roll(Some((99, 5)), 100, 5));
    assert!(roll(Some((100, 5)), 100, 5));
    assert!(!roll(Some((0, 5)), 100, 5 + DELTA_END - 1));
    assert!(roll(Some((0, 5)), 100, 5 + DELTA_END));
}
