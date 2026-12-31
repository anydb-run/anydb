//! Lock-free spare-block cache shared by the unbounded segmented queues.
//!
//! A drained block is parked in the first free slot instead of returning to the
//! allocator, and the next block switch reuses one. Every slot is a null-or-block
//! `AtomicPtr`, so the pool needs no lock and no extra allocation.

use alloc::boxed::Box;
use core::{
  ptr::{self, NonNull},
  sync::atomic::{AtomicPtr, Ordering},
};

use crate::pad::CachePad;

/// One block type a [`SparePool`] can allocate, reset and recycle.
pub(crate) trait SpareBlock: Sized {
  /// Allocates a fresh block outside the pool.
  fn alloc_block() -> NonNull<Self>;

  /// Clears the links and per-slot state before a pooled block is reused.
  ///
  /// # Safety
  ///
  /// The caller owns `ptr` exclusively from the spare pool.
  unsafe fn prepare_reuse(ptr: NonNull<Self>);
}

/// Fixed-size, lock-free spare pool of `N` block pointers, shared by every
/// producer and the single consumer of a segmented queue.
pub(crate) struct SparePool<B, const N: usize> {
  slot_li: [CachePad<AtomicPtr<B>>; N],
}

impl<B, const N: usize> SparePool<B, N> {
  /// Creates an empty pool without touching the allocator.
  #[inline]
  pub(crate) const fn new() -> Self {
    Self {
      slot_li: [const { CachePad::new(AtomicPtr::new(ptr::null_mut())) }; N],
    }
  }

  /// Empties the pool, handing every block to `free`, and returns the count.
  pub(crate) fn trim(&self, mut free: impl FnMut(*mut B)) -> usize {
    let mut freed = 0usize;
    for slot in &self.slot_li {
      let raw = slot.swap(ptr::null_mut(), Ordering::AcqRel);
      if !raw.is_null() {
        free(raw);
        freed += 1;
      }
    }
    freed
  }

  /// Takes one cached block, or `None` when the pool is empty.
  #[inline]
  pub(crate) fn take(&self) -> Option<*mut B> {
    for slot in &self.slot_li {
      // Plain read first: an empty slot needs no RMW, so probing it causes no
      // cross-core MESI invalidation of the line.
      if slot.load(Ordering::Relaxed).is_null() {
        continue;
      }
      let raw = slot.swap(ptr::null_mut(), Ordering::Acquire);
      if !raw.is_null() {
        return Some(raw);
      }
    }
    None
  }

  /// Parks `block` in the first free slot, returning `false` when the pool is full.
  #[inline]
  pub(crate) fn put(&self, block: *mut B) -> bool {
    for slot in &self.slot_li {
      // Plain read first: a busy slot is skipped without an RMW store, so a
      // probe leaves the cached line in the other core's state untouched.
      if !slot.load(Ordering::Relaxed).is_null() {
        continue;
      }
      if slot
        .compare_exchange(ptr::null_mut(), block, Ordering::Release, Ordering::Relaxed)
        .is_ok()
      {
        return true;
      }
    }
    false
  }
}

/// Allocates a block outside the pool; kept out of line as the rare fallback.
#[cold]
#[inline(never)]
fn alloc_slow<B: SpareBlock>() -> NonNull<B> {
  B::alloc_block()
}

/// Returns a block to the allocator; kept out of line as the rare fallback.
///
/// # Safety
///
/// The caller owns `old` exclusively and it was created by `Box::into_raw`.
#[cold]
#[inline(never)]
unsafe fn free_slow<B>(old: NonNull<B>) {
  // SAFETY: exclusive ownership per the caller contract.
  drop(unsafe { Box::from_raw(old.as_ptr()) });
}

impl<B: SpareBlock, const N: usize> SparePool<B, N> {
  /// Releases every cached block back to the allocator and returns the count.
  pub(crate) fn trim_boxed(&self) -> usize {
    // SAFETY: every handed-out block was created by `Box::into_raw` and is
    // exclusively owned by the pool until this swap removes it.
    self.trim(|raw| drop(unsafe { Box::from_raw(raw) }))
  }

  /// Takes a pooled block after resetting it, or allocates a fresh one.
  ///
  /// Hot on every chunk rollover, so only the allocator fallback is out of line.
  #[inline]
  pub(crate) fn take_or_alloc(&self) -> NonNull<B> {
    let Some(raw) = self.take() else {
      return alloc_slow::<B>();
    };
    // SAFETY: `raw` came from `Box::into_raw` and the pool held the only reference.
    let nn = unsafe { NonNull::new_unchecked(raw) };
    // SAFETY: the pool handed out exclusive ownership of `nn`.
    unsafe { B::prepare_reuse(nn) };
    nn
  }

  /// Hands a drained block back to the pool, or frees it when the pool is full.
  ///
  /// Hot on every chunk rollover, so only the free fallback is out of line.
  #[inline]
  pub(crate) fn recycle_boxed(&self, old: NonNull<B>) {
    if !self.put(old.as_ptr()) {
      // SAFETY: the caller owns `old` exclusively and the pool declined it.
      unsafe { free_slow(old) };
    }
  }
}
