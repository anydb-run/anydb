//! Allocation-count regression tests for `0_base_r37b02` (`hio_buf`).

#![cfg(not(miri))]

use std::{
  alloc::{GlobalAlloc, Layout, System},
  cell::Cell,
};

use hio_buf::LocalBufMut;

thread_local! {
  static ARMED: Cell<bool> = const { Cell::new(false) };
  static ALLOC_CNT: Cell<usize> = const { Cell::new(0) };
}

struct CountAlloc;

// SAFETY: forwards every allocation call verbatim to `System`.
unsafe impl GlobalAlloc for CountAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    // SAFETY: `layout` satisfies the caller contract.
    let ptr = unsafe { System.alloc(layout) };
    if !ptr.is_null() {
      ARMED.with(|armed| {
        if armed.get() {
          ALLOC_CNT.with(|cnt| cnt.set(cnt.get() + 1));
        }
      });
    }
    ptr
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    // SAFETY: `layout` satisfies the caller contract.
    let ptr = unsafe { System.alloc_zeroed(layout) };
    if !ptr.is_null() {
      ARMED.with(|armed| {
        if armed.get() {
          ALLOC_CNT.with(|cnt| cnt.set(cnt.get() + 1));
        }
      });
    }
    ptr
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    // SAFETY: caller upholds `GlobalAlloc::realloc` preconditions.
    let out = unsafe { System.realloc(ptr, layout, new_size) };
    if !out.is_null() {
      ARMED.with(|armed| {
        if armed.get() {
          ALLOC_CNT.with(|cnt| cnt.set(cnt.get() + 1));
        }
      });
    }
    out
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: caller upholds `GlobalAlloc::dealloc` preconditions.
    unsafe { System.dealloc(ptr, layout) };
  }
}

#[global_allocator]
static GLOBAL_ALLOC: CountAlloc = CountAlloc;

fn count_allocs<T>(f: impl FnOnce() -> T) -> (T, usize) {
  ALLOC_CNT.with(|cnt| cnt.set(0));
  ARMED.with(|armed| armed.set(true));
  let out = f();
  ARMED.with(|armed| armed.set(false));
  (out, ALLOC_CNT.with(Cell::get))
}

#[test]
fn shared_reserve_slow_keeps_shared_backing_with_zero_split_alloc() {
  let mut buf = LocalBufMut::with_shared_cap(128);
  buf.put_slice(&[0x11u8; 64]);
  // Pin the initial block so `reserve_slow` must allocate a new block instead
  // of reclaiming the prefix in place.
  let pinned = buf.split_to_frozen(64);
  buf.put_slice(&[0x22u8; 512]);
  assert_eq!(buf.len(), 512);

  let ((a, b), allocs) = count_allocs(|| {
    let a = buf.split_to_frozen(256);
    let b = buf.split_to_frozen(256);
    (a, b)
  });
  assert_eq!(
    allocs, 0,
    "split_to_frozen after shared reserve_slow must allocate 0 DetachedShared boxes"
  );
  assert_eq!(a.as_slice(), &[0x22u8; 256]);
  assert_eq!(b.as_slice(), &[0x22u8; 256]);
  assert_eq!(pinned.as_slice(), &[0x11u8; 64]);

  // Dropping sibling views lets `clear()` reclaim the entire grown shared block.
  drop((a, b));
  buf.clear();
  assert!(buf.cap() >= 512);
}

#[test]
fn headless_reserve_slow_still_works_and_splits() {
  let mut buf = LocalBufMut::with_cap(64);
  buf.put_slice(&[0xaau8; 256]);
  assert_eq!(buf.len(), 256);
  let head = buf.split_to_frozen(128);
  assert_eq!(head.as_slice(), &[0xaau8; 128]);
  assert_eq!(buf.as_slice(), &[0xaau8; 128]);
}
