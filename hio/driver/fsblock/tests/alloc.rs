//! Heap allocations of the pool's blocking helpers.
#![cfg(all(unix, not(miri)))]

use core::hint::black_box;
use std::{
  alloc::{GlobalAlloc, Layout, System},
  future::Future,
  pin::pin,
  sync::atomic::{AtomicUsize, Ordering},
  task::{Context, Poll, Waker},
  thread,
};

use hio_fsblock::FsPool;
use hio_trait::{AuxDrain, IoResult, RemoteWake};

/// System allocator wrapper counting every allocation of the process.
struct Counting;

/// Number of allocations performed since the counter was last reset.
static ALLOC_CNT: AtomicUsize = AtomicUsize::new(0);

// SAFETY: every method forwards to the system allocator unchanged and only
// bumps a counter around the call.
unsafe impl GlobalAlloc for Counting {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    ALLOC_CNT.fetch_add(1, Ordering::Relaxed);
    // SAFETY: forwarded to the system allocator.
    unsafe { System.alloc(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: forwarded to the system allocator.
    unsafe { System.dealloc(ptr, layout) }
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    ALLOC_CNT.fetch_add(1, Ordering::Relaxed);
    // SAFETY: forwarded to the system allocator.
    unsafe { System.realloc(ptr, layout, new_size) }
  }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// Wake handle of a pool whose future is re-polled by a test loop.
#[derive(Clone, Copy)]
struct NopWake;

impl RemoteWake for NopWake {
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }
}

/// Drives one future to completion, draining the pool on every pending poll.
fn block_on<F: Future>(future: F, pool: &FsPool) -> F::Output {
  let mut future = pin!(future);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    match future.as_mut().poll(&mut cx) {
      Poll::Ready(out) => return out,
      Poll::Pending => {
        let _ = pool.drain();
        thread::yield_now();
      }
    }
  }
}

#[test]
fn unit_task_allocates_only_its_closure() {
  let pool = FsPool::start(NopWake, "hio-fsblock-alloc-test").expect("the disk pool starts");
  // Warm the slab page, the outcome vectors and the drain scratch buffers so
  // the measured calls reuse them.
  for _ in 0..4 {
    let token = 0u64;
    let _ = block_on(
      pool.run_blocking_unit_with((), move || {
        black_box(token);
        Ok(())
      }),
      &pool,
    );
    let token = 0u64;
    let _ = block_on(
      pool.run_blocking_with((), move || {
        let _ = token;
        Ok(token)
      }),
      &pool,
    );
  }

  let token = 1u64;
  ALLOC_CNT.store(0, Ordering::SeqCst);
  let _ = block_on(
    pool.run_blocking_unit_with((), move || {
      black_box(token);
      Ok(())
    }),
    &pool,
  );
  let unit = ALLOC_CNT.load(Ordering::SeqCst);

  let token = 1u64;
  ALLOC_CNT.store(0, Ordering::SeqCst);
  let _ = block_on(
    pool.run_blocking_with((), move || {
      let _ = token;
      Ok(token)
    }),
    &pool,
  );
  let generic = ALLOC_CNT.load(Ordering::SeqCst);

  assert_eq!(unit, 1, "a unit task allocates only its boxed closure");
  assert!(
    generic <= 2,
    "a value task allocates its closure and result slot: {generic}"
  );
}
