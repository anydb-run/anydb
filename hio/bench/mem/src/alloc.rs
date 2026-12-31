//! Counting global allocator for deterministic userspace heap accounting.

use core::{
  alloc::{GlobalAlloc, Layout},
  sync::atomic::{AtomicUsize, Ordering},
};
use std::alloc::System;

/// Global allocator wrapper tracking live and peak allocated bytes.
pub struct CountingAlloc;

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;

#[expect(
  clippy::disallowed_types,
  reason = "global allocator accounting runs before executor state and across OS callbacks"
)]
static LIVE_BYTE_CNT: AtomicUsize = AtomicUsize::new(0);

#[expect(
  clippy::disallowed_types,
  reason = "global allocator accounting runs before executor state and across OS callbacks"
)]
static PEAK_BYTE_CNT: AtomicUsize = AtomicUsize::new(0);

#[inline]
fn record_alloc(size: usize) {
  let prev = LIVE_BYTE_CNT.fetch_add(size, Ordering::Relaxed);
  let next = prev.saturating_add(size);
  PEAK_BYTE_CNT.fetch_max(next, Ordering::Relaxed);
}

#[inline]
fn record_dealloc(size: usize) {
  LIVE_BYTE_CNT.fetch_sub(size, Ordering::Relaxed);
}

/// Returns current live heap bytes observed by [`CountingAlloc`].
#[inline]
pub fn live_byte_cnt() -> u64 {
  LIVE_BYTE_CNT.load(Ordering::SeqCst) as u64
}

/// Returns peak live heap bytes observed since process start or [`reset_peak`].
#[inline]
pub fn peak_byte_cnt() -> u64 {
  PEAK_BYTE_CNT.load(Ordering::SeqCst) as u64
}

/// Resets the peak watermark to the current live byte count.
#[inline]
pub fn reset_peak() {
  let live = LIVE_BYTE_CNT.load(Ordering::SeqCst);
  PEAK_BYTE_CNT.store(live, Ordering::SeqCst);
}

// SAFETY: All `GlobalAlloc` methods delegate directly to `System` with unchanged pointers and layouts.
unsafe impl GlobalAlloc for CountingAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    // SAFETY: Caller upholds non-zero `layout` invariants required by `GlobalAlloc`.
    let ptr = unsafe { System.alloc(layout) };
    if !ptr.is_null() {
      record_alloc(layout.size());
    }
    ptr
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    // SAFETY: Caller upholds `GlobalAlloc::alloc_zeroed` invariants.
    let ptr = unsafe { System.alloc_zeroed(layout) };
    if !ptr.is_null() {
      record_alloc(layout.size());
    }
    ptr
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: `ptr` was returned by `System` with matching `layout`.
    unsafe { System.dealloc(ptr, layout) };
    record_dealloc(layout.size());
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    // SAFETY: `ptr` and `layout` match the prior `System` allocation.
    let next = unsafe { System.realloc(ptr, layout, new_size) };
    if !next.is_null() {
      if new_size >= layout.size() {
        record_alloc(new_size - layout.size());
      } else {
        record_dealloc(layout.size() - new_size);
      }
    }
    next
  }
}
