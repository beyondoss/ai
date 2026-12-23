//! The running jobs' output budget ([`crate::Options::running_bytes`]): the shell around
//! `execd_jobs::running`. A running job holds a share under its mark until it ends or is removed. The level is
//! recomputed when a share is taken or given back, and each ring reads it when it next keeps a chunk.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use execd_jobs::running::{self, Claim};

use crate::proc::locked;

#[derive(Default)]
struct Shares {
    /// What each running job wants, by its mark.
    by_mark: HashMap<String, u64>,
    /// The same wants, ascending.
    wants: Vec<u64>,
}

pub(crate) struct Budget {
    /// 0: no total.
    total: u64,
    /// What a start that asks for nothing wants.
    default: u64,
    shares: Mutex<Shares>,
    /// The most any running job may keep; `u64::MAX` while everything wanted fits.
    level: Arc<AtomicU64>,
}

impl Budget {
    pub fn new(total: u64, default: u64) -> Self {
        Self {
            total,
            default,
            shares: Mutex::default(),
            level: Arc::new(AtomicU64::new(u64::MAX)),
        }
    }

    /// A start's claim. `Err`: it does not fit, and this is the most that would.
    pub fn admit(&self, mark: &str, want: u64) -> Result<(), u64> {
        let mut shares = locked(&self.shares);
        let others = shares.wants.iter().fold(0u64, |a, &w| a.saturating_add(w));
        match running::claim(want, self.default, others, self.total) {
            Claim::Fits => {
                self.take(&mut shares, mark, want);
                Ok(())
            }
            Claim::Over { fits } => Err(fits),
        }
    }

    /// The share of a job that is already running (a restart): never refused.
    pub fn adopt(&self, mark: &str, want: u64) {
        self.take(&mut locked(&self.shares), mark, want);
    }

    fn take(&self, shares: &mut Shares, mark: &str, want: u64) {
        if shares.by_mark.insert(mark.to_owned(), want).is_none() {
            let at = shares.wants.partition_point(|&w| w < want);
            shares.wants.insert(at, want);
            self.settle(shares);
        }
    }

    /// The job ended or is gone. A second call does nothing.
    pub fn release(&self, mark: &str) {
        let mut shares = locked(&self.shares);
        if let Some(want) = shares.by_mark.remove(mark) {
            let at = shares.wants.partition_point(|&w| w < want);
            shares.wants.remove(at);
            self.settle(&shares);
        }
    }

    /// Whether the job of `mark` runs on this budget.
    pub fn holds(&self, mark: &str) -> bool {
        locked(&self.shares).by_mark.contains_key(mark)
    }

    fn settle(&self, shares: &Shares) {
        if self.total > 0 {
            self.level.store(
                running::water_level(&shares.wants, self.total),
                Ordering::Release,
            );
        }
    }

    /// The level, for a ring to read.
    pub fn level(&self) -> Arc<AtomicU64> {
        self.level.clone()
    }
}
