//! Process-wide answer of the `io_uring` availability probe.
//!
//! Every shard of one process asks the same kernel question, so the answer is
//! kept in one word shared across core boundaries. The `epoll` fallback itself
//! stays per-loop; only this capability answer crosses.
#![expect(
  clippy::disallowed_types,
  reason = "the capability answer is one atomic word every shard reads, so it needs cross-core atomics"
)]

use std::sync::atomic::{AtomicU8, Ordering};

/// Availability of the `io_uring` backend, as last answered by a probe.
///
/// The answer is revisitable: a ring the kernel built earlier can be refused
/// later, because `io_uring` can be disabled at run time, so a cached `true`
/// must be able to fall back to a cached `false`. A `OnceLock` cannot make that
/// transition, which left every later shard repeating a failing setup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(super) enum UringState {
  /// No driver has probed the kernel yet.
  Unknown = 0,
  /// The last probe built a ring.
  Available = 1,
  /// The last probe reported a capability refusal.
  Unavailable = 2,
}

/// Process-wide cache of the [`UringState`] answer.
///
/// The word is a cache, not a synchronisation primitive: a driver reads it once
/// at construction and writes a capability answer back, so relaxed accesses
/// suffice. Two drivers that probe at the same time may both build a ring and
/// write the same answer, and a stale read costs one redundant probe.
pub(super) struct UringCache(AtomicU8);

impl UringCache {
  /// Creates a cache that has not been answered yet.
  pub(super) const fn new() -> Self {
    Self(AtomicU8::new(UringState::Unknown as u8))
  }

  /// Reads the cached answer.
  #[inline]
  pub(super) fn get(&self) -> UringState {
    match self.0.load(Ordering::Relaxed) {
      value if value == UringState::Available as u8 => UringState::Available,
      value if value == UringState::Unavailable as u8 => UringState::Unavailable,
      _ => UringState::Unknown,
    }
  }

  /// Overwrites the cached answer.
  #[inline]
  pub(super) fn set(&self, state: UringState) {
    self.0.store(state as u8, Ordering::Relaxed);
  }
}

/// Answer shared by every automatic driver of this process.
pub(super) static URING_CACHE: UringCache = UringCache::new();
