//! Cross-core atomic wrappers and shared queue handle for higher runtime layers.

use alloc::sync::Arc;
use core::sync::atomic::{AtomicU32, AtomicU64, Ordering};

use crate::{MpscSeg, raw::RawQueue};

/// Monotonic 64-bit identifier source safe to share across OS threads.
pub struct IdSeq(AtomicU64);

impl IdSeq {
  /// Builds a sequence starting at `start`.
  #[inline]
  pub const fn new(start: u64) -> Self {
    Self(AtomicU64::new(start))
  }

  /// Returns the current identifier and advances the sequence by one.
  #[inline]
  pub fn next_relaxed(&self) -> u64 {
    self.0.fetch_add(1, Ordering::Relaxed)
  }

  /// Acquire-loads the current identifier.
  #[inline]
  pub fn load_acquire(&self) -> u64 {
    self.0.load(Ordering::Acquire)
  }

  /// Advances the sequence by one with `AcqRel` ordering, returning the previous value.
  #[inline]
  pub fn fetch_add_acqrel(&self) -> u64 {
    self.0.fetch_add(1, Ordering::AcqRel)
  }
}

/// 32-bit atomic reference-count word safe to share across core boundaries.
#[repr(transparent)]
pub struct AtomicRefWord(AtomicU32);

impl AtomicRefWord {
  /// Builds a word initialized to `val`.
  #[inline]
  pub const fn new(val: u32) -> Self {
    Self(AtomicU32::new(val))
  }

  /// Acquire-loads the current word.
  #[inline]
  pub fn load_acquire(&self) -> u32 {
    self.0.load(Ordering::Acquire)
  }

  /// Adds one reference without ordering constraints, returning the previous value.
  #[inline]
  pub fn inc_relaxed(&self) -> u32 {
    self.0.fetch_add(1, Ordering::Relaxed)
  }

  /// Removes one reference with `AcqRel` ordering, returning the previous value.
  #[inline]
  pub fn dec_acqrel(&self) -> u32 {
    self.0.fetch_sub(1, Ordering::AcqRel)
  }

  /// Publishes a bit mask with `AcqRel` ordering, returning the previous value.
  #[inline]
  pub fn or_acqrel(&self, bits: u32) -> u32 {
    self.0.fetch_or(bits, Ordering::AcqRel)
  }
}

/// Cloneable shared handle to an unbounded segmented MPSC queue.
#[derive(Debug)]
pub struct SharedMpscSeg<T>(Arc<MpscSeg<T>>);

impl<T> SharedMpscSeg<T> {
  /// Creates a fresh shared segmented MPSC queue.
  #[inline]
  pub fn new() -> Self {
    Self(Arc::new(MpscSeg::new()))
  }

  /// Pushes `item` onto the shared queue from any producer thread.
  #[inline]
  pub fn push(&self, item: T) {
    self.0.push(item);
  }

  /// Attempts to pop one item from the single consumer side.
  ///
  /// # Safety
  ///
  /// The caller must be the single consumer of this queue.
  #[inline]
  pub unsafe fn try_pop(&self) -> Option<T> {
    // SAFETY: forwarded from this function's contract.
    unsafe { self.0.try_pop() }
  }
}

impl<T> Default for SharedMpscSeg<T> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl<T> Clone for SharedMpscSeg<T> {
  #[inline]
  fn clone(&self) -> Self {
    Self(Arc::clone(&self.0))
  }
}
