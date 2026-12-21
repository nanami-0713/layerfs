//! Fixed saturating loss counters with explicit overflow state.
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
pub(crate) struct Counter {
    value: AtomicU64,
    overflow: AtomicBool,
}
impl Counter {
    pub(crate) const fn new() -> Self {
        Self {
            value: AtomicU64::new(0),
            overflow: AtomicBool::new(false),
        }
    }
    pub(crate) fn add(&self, n: u64) {
        let mut current = self.value.load(Ordering::Relaxed);
        let old = loop {
            match self.value.compare_exchange_weak(
                current,
                current.saturating_add(n),
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(prev) => break prev,
                Err(observed) => current = observed,
            }
        };
        if old.checked_add(n).is_none() {
            self.overflow.store(true, Ordering::Relaxed);
        }
    }
    pub(crate) fn value(&self) -> u64 {
        self.value.load(Ordering::Relaxed)
    }
    pub(crate) fn overflowed(&self) -> bool {
        self.overflow.load(Ordering::Relaxed)
    }
}
