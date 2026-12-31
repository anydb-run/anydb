//! Single-bit spin lock over an `AtomicU8` word, shared by [`crate::wait::SingleWait`].
//!
//! Acquisition is a `fetch_or` plus a backoff spin; release publishes the
//! bit-free value with `Release`, so the same store also carries any state
//! transition decided under the lock.

use core::sync::atomic::{AtomicU8, Ordering};

use hio_queue::Backoff;

/// Acquires `bit` on `word`, spinning with backoff until the bit is free.
///
/// Returns the whole word observed before `bit` was set.
#[inline]
pub(crate) fn lock_bit(word: &AtomicU8, bit: u8) -> u8 {
  let mut backoff = Backoff::new();
  loop {
    let prev = word.fetch_or(bit, Ordering::AcqRel);
    if (prev & bit) == 0 {
      return prev;
    }
    while (word.load(Ordering::Relaxed) & bit) != 0 {
      backoff.spin();
    }
  }
}

/// Releases `bit` by publishing `val` (already bit-free) with one `Release` store.
#[inline]
pub(crate) fn unlock_store(word: &AtomicU8, bit: u8, val: u8) {
  word.store(val & !bit, Ordering::Release);
}
