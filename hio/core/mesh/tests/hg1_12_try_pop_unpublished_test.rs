//! HG1_12: deterministic inflight-publish window test for `MpscInbox::try_pop`.
//!
//! A producer claims its ticket before allocating and publishing the first
//! block. Pausing that allocation lets the test observe the claimed-but-not-
//! published state and prove `try_pop` returns immediately without yielding the
//! consumer thread.

use core::{
  alloc::{GlobalAlloc, Layout},
  cell::Cell,
  hint::spin_loop,
  sync::atomic::{AtomicBool, Ordering},
};
use std::{
  alloc::System,
  thread,
  time::{Duration, Instant},
};

use hio_mesh::MpscInbox;

static ALLOC_GATE: AtomicBool = AtomicBool::new(false);
static PAUSED_IN_ALLOC: AtomicBool = AtomicBool::new(false);
static RELEASE_ALLOC: AtomicBool = AtomicBool::new(false);

thread_local! {
  static TRACK_PRODUCER: Cell<bool> = const { Cell::new(false) };
}

/// Global allocator that pauses only the armed producer thread inside its block
/// allocation, which happens after the push ticket claim.
struct GateAlloc;

/// Releases a paused producer even when the test unwinds during an assertion.
struct ReleaseOnDrop;

impl Drop for ReleaseOnDrop {
  fn drop(&mut self) {
    RELEASE_ALLOC.store(true, Ordering::Release);
  }
}

fn maybe_pause_producer() {
  let tracked = matches!(TRACK_PRODUCER.try_with(Cell::get), Ok(true));
  if !tracked || !ALLOC_GATE.load(Ordering::Acquire) {
    return;
  }
  if ALLOC_GATE
    .compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire)
    .is_ok()
  {
    PAUSED_IN_ALLOC.store(true, Ordering::Release);
    while !RELEASE_ALLOC.load(Ordering::Acquire) {
      spin_loop();
    }
  }
}

// SAFETY: every path delegates to the system allocator with the same layout.
unsafe impl GlobalAlloc for GateAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    maybe_pause_producer();
    // SAFETY: delegates the original layout unchanged.
    unsafe { System.alloc(layout) }
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    maybe_pause_producer();
    // SAFETY: delegates the original layout unchanged.
    unsafe { System.alloc_zeroed(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: `ptr` came from the system allocator with this layout.
    unsafe { System.dealloc(ptr, layout) }
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    // SAFETY: `ptr` came from the system allocator with `layout`.
    unsafe { System.realloc(ptr, layout, new_size) }
  }
}

#[global_allocator]
static ALLOC: GateAlloc = GateAlloc;

#[test]
fn hg1_12_try_pop_does_not_spin_or_yield_on_unpublished_ticket() {
  let inbox = MpscInbox::<usize>::new();
  let push = inbox.producer();

  thread::scope(|scope| {
    scope.spawn(move || {
      let _ = TRACK_PRODUCER.try_with(|flag| flag.set(true));
      RELEASE_ALLOC.store(false, Ordering::Release);
      PAUSED_IN_ALLOC.store(false, Ordering::Release);
      ALLOC_GATE.store(true, Ordering::Release);
      push.push(7);
      let _ = TRACK_PRODUCER.try_with(|flag| flag.set(false));
    });

    let _release = ReleaseOnDrop;
    let wait_start = Instant::now();
    while !PAUSED_IN_ALLOC.load(Ordering::Acquire) {
      if wait_start.elapsed() > Duration::from_secs(5) {
        RELEASE_ALLOC.store(true, Ordering::Release);
        break;
      }
      thread::yield_now();
    }
    assert!(
      PAUSED_IN_ALLOC.load(Ordering::Acquire),
      "producer did not pause inside its post-claim block allocation"
    );
    assert!(inbox.has_pending(), "claimed ticket must count as pending");

    let start = Instant::now();
    for _ in 0..10_000 {
      assert_eq!(inbox.try_pop(), None);
    }
    // 10,000 non-blocking calls must finish in sub-millisecond average time.
    // A single yield_now per call would cost tens of milliseconds in the best
    // case and seconds under host load, so a 500ms bound still rejects any
    // blocking spin while tolerating scheduler jitter in unoptimized builds.
    let elapsed = start.elapsed();
    assert!(
      elapsed < Duration::from_millis(500),
      "try_pop stalled on an unpublished ticket: {:?}",
      elapsed
    );
    assert!(PAUSED_IN_ALLOC.load(Ordering::Acquire));

    RELEASE_ALLOC.store(true, Ordering::Release);
  });

  assert_eq!(inbox.try_pop(), Some(7));
  assert_eq!(inbox.try_pop(), None);
}
