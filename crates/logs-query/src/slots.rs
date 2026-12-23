//! A set of nonzero words in one allocation of eight bytes a slot, so that what it holds is what its length
//! says. A word is found by its high bits; the `low` bits under them may carry a count.

use std::hash::{BuildHasher as _, RandomState};

/// The slots of the first allocation.
const FIRST: usize = 64;

#[derive(Default)]
pub(crate) struct Slots {
    /// A power of two of them, or none. Zero is an empty one; at most 7 in 8 are filled.
    slots: Vec<u64>,
    used: usize,
    /// Drawn for each set: what a caller's values are cannot be chosen to fall into one run of slots.
    seed: RandomState,
}

impl Slots {
    pub(crate) fn len(&self) -> usize {
        self.used
    }

    /// Where the word whose high bits are `key` is, or the empty slot it would go into. There must be slots.
    fn place(&self, key: u64, low: u32) -> usize {
        let mask = self.slots.len() - 1;
        let mut at = self.seed.hash_one(key) as usize & mask;
        while self.slots[at] != 0 && self.slots[at] >> low != key {
            at = (at + 1) & mask;
        }
        at
    }

    /// The word of `key`, if it is here.
    pub(crate) fn get_mut(&mut self, key: u64, low: u32) -> Option<&mut u64> {
        if self.slots.is_empty() {
            return None;
        }
        let at = self.place(key, low);
        self.slots.get_mut(at).filter(|word| **word != 0)
    }

    /// Put in `word`, which is not zero and whose high bits are not here yet.
    pub(crate) fn insert(&mut self, word: u64, low: u32) {
        if (self.used + 1) * 8 > self.slots.len() * 7 {
            let next = (self.slots.len() * 2).max(FIRST);
            let old = std::mem::replace(&mut self.slots, vec![0; next]);
            for word in old.into_iter().filter(|&w| w != 0) {
                let at = self.place(word >> low, low);
                self.slots[at] = word;
            }
        }
        let at = self.place(word >> low, low);
        self.slots[at] = word;
        self.used += 1;
    }

    /// The words, in order: in the slots themselves, so nothing is allocated.
    pub(crate) fn into_sorted(mut self) -> Vec<u64> {
        self.slots.retain(|&w| w != 0);
        self.slots.sort_unstable();
        self.slots
    }
}
