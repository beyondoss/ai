//! `word~` and `"a b"~3`: matching by whole words, as Lucene does.
//!
//! A word is a longest run of letters, digits and `_`. Words are compared in any case.

use std::fmt;

use rapidfuzz::distance::osa;

fn words(text: &str) -> impl Iterator<Item = &str> {
    text.split(|c: char| !is_word(c)).filter(|w| !w.is_empty())
}

pub(crate) fn is_word(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}

/// One spelling for a letter in any case, as a pattern's `(?i)` has it: `Σ`, `σ` and `ς` are one.
fn fold(c: char) -> char {
    let mut upper = c.to_uppercase();
    let one = match (upper.next(), upper.next()) {
        (Some(u), None) => u,
        _ => c,
    };
    one.to_lowercase().next().unwrap_or(one)
}

fn folded(word: &str) -> impl DoubleEndedIterator<Item = char> + Clone {
    word.chars().map(fold)
}

/// The words of a phrase, folded to one case.
pub(crate) fn split(phrase: &str) -> Vec<String> {
    words(phrase).map(|w| folded(w).collect()).collect()
}

/// A word within `distance` edits: a letter added, dropped or changed, or two neighbours swapped.
pub(crate) struct Fuzzy {
    pub(crate) word: String,
    pub(crate) distance: u8,
    against: osa::BatchComparator<char>,
}

impl fmt::Debug for Fuzzy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}~{}", self.word, self.distance)
    }
}

impl Fuzzy {
    pub(crate) fn new(word: &str, distance: u8) -> Fuzzy {
        let word: String = folded(word).collect();
        Fuzzy {
            against: osa::BatchComparator::new(word.chars()),
            word,
            distance,
        }
    }

    /// Whether any word of `text` is near enough.
    pub(crate) fn found(&self, text: &str) -> bool {
        let within = osa::Args::default().score_cutoff(usize::from(self.distance));
        words(text).any(|w| {
            self.against
                .distance_with_args(folded(w), &within)
                .is_some()
        })
    }
}

/// The most words a phrase with `~` takes.
pub(crate) const NEAR_WORDS: usize = 16;

/// Lucene's sloppy phrase: each word at a place of its own, `q` being that place less the word's
/// place in the phrase, and the largest `q` at most `slop` above the smallest.
pub(crate) fn near(text: &str, phrase: &[String], slop: u32) -> bool {
    let mut at: Vec<Vec<i64>> = vec![Vec::new(); phrase.len()];
    for (place, word) in (0i64..).zip(words(text)) {
        for (wanted, found) in phrase.iter().zip(&mut at) {
            if folded(word).eq(wanted.chars()) {
                found.push(place);
            }
        }
    }
    let slop = i64::from(slop);
    // The smallest `q` of a match is some word's: try each.
    (0i64..).zip(&at).any(|(i, places)| {
        places.iter().any(|p| {
            let least = p - i;
            let mut taken = [i64::MIN; NEAR_WORDS];
            // The windows start one apart in phrase order, so the earliest free place is best.
            (0i64..).zip(&at).enumerate().all(|(n, (j, places))| {
                let from = places.partition_point(|p| *p < least + j);
                let free = places[from..]
                    .iter()
                    .take_while(|p| **p <= least + j + slop)
                    .find(|p| !taken.contains(p));
                free.inspect(|p| taken[n] = **p).is_some()
            })
        })
    })
}
