//! A warm `freeze`/drop cycle must not touch the allocator.
//!
//! The integration test runs in its own process, so the global counter sees
//! only this test's allocations.

use std::{
  alloc::{GlobalAlloc, Layout, System},
  sync::atomic::{AtomicUsize, Ordering},
};

use hio_buf::{BufPool, SizeClass};

struct Counting;

#[expect(
  clippy::disallowed_types,
  reason = "a process-global allocator counter needs one atomic"
)]
static ALLOC_CNT: AtomicUsize = AtomicUsize::new(0);

// SAFETY: every method forwards to `System` with the caller's layout unchanged.
unsafe impl GlobalAlloc for Counting {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    ALLOC_CNT.fetch_add(1, Ordering::Relaxed);
    // SAFETY: the caller upholds the `GlobalAlloc` contract.
    unsafe { System.alloc(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: the caller upholds the `GlobalAlloc` contract.
    unsafe { System.dealloc(ptr, layout) }
  }
}

#[global_allocator]
static ALLOC: Counting = Counting;

#[test]
fn warm_freeze_cycle_allocates_nothing() {
  let pool = BufPool::new();
  let class = SizeClass::K4;

  // Warm the arena and the cached header.
  for _ in 0..2 {
    let mut buf = pool.alloc(class);
    // SAFETY: only the first byte is written and then published.
    unsafe { buf.as_uninit_mut()[0].write(7) };
    // SAFETY: the write above initialized the first byte.
    unsafe { buf.set_len(1) };
    let frozen = buf.freeze();
    assert_eq!(&*frozen, &[7]);
  }
  assert_eq!(pool.live_block_cnt(class), 0);

  let before = ALLOC_CNT.load(Ordering::Relaxed);
  for _ in 0..64 {
    let mut buf = pool.alloc(class);
    // SAFETY: only the first byte is written and then published.
    unsafe { buf.as_uninit_mut()[0].write(1) };
    // SAFETY: the write above initialized the first byte.
    unsafe { buf.set_len(1) };
    let frozen = buf.freeze();
    assert_eq!(frozen.len(), 1);
  }
  assert_eq!(
    ALLOC_CNT.load(Ordering::Relaxed),
    before,
    "a warm freeze/drop cycle must not allocate"
  );
}
