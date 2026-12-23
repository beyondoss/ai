//! The keepers' state, which only the kernel writes: the shell reads it through `Deref` and changes it by handing
//! the kernel an event. An assignment to a field does not compile, so the keeper models cover every write.

use std::ops::Deref;

use execd_jobs::keeper::{K, KAct, KEv, P, PAct, PEv, pstep, step};

pub(crate) struct Decided<T>(T);

impl<T> Decided<T> {
    pub(crate) fn new(state: T) -> Self {
        Self(state)
    }
}

impl<T> Deref for Decided<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

impl Decided<K> {
    pub(crate) fn step(&mut self, ev: KEv) -> KAct {
        step(&mut self.0, ev)
    }
}

impl Decided<P> {
    pub(crate) fn step(&mut self, ev: PEv) -> PAct {
        pstep(&mut self.0, ev)
    }
}
