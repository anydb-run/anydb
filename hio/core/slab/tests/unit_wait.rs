//! `WaitSet` registration, cancellation and drain behavior.

use core::{
  ptr,
  task::{RawWaker, RawWakerVTable, Waker},
};

use hio_slab::wait::{WaitId, WaitSet};

/// Builds handles that compare equal with `Waker::will_wake`.
///
/// `Waker::noop()` handles can carry different vtables in this test target, so
/// the refresh test needs one stable vtable shared by every handle.
fn test_waker() -> Waker {
  static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, noop, noop, noop);

  fn clone(data: *const ()) -> RawWaker {
    RawWaker::new(data, &VTABLE)
  }

  fn noop(_data: *const ()) {}

  // SAFETY: the vtable never dereferences the null data pointer.
  unsafe { Waker::from_raw(RawWaker::new(ptr::null(), &VTABLE)) }
}

/// Two waits receive distinct identities, and taking one leaves the rest parked.
#[test]
fn take_one_peeks_one_registration() {
  let waker = test_waker();
  let mut wait = WaitSet::new();
  let (a, stale_a) = wait.park(WaitId::None, &waker);
  let (b, stale_b) = wait.park(WaitId::None, &waker);
  assert!(stale_a.is_none() && stale_b.is_none());
  assert!(matches!(a, WaitId::One(_)));
  assert!(matches!(b, WaitId::Key(_)));
  assert_ne!(a, b);

  let (taken, _) = wait.take_one().expect("one wait is parked");
  assert_eq!(taken, a, "the inline registration goes first");
  assert!(!wait.is_empty(), "the competing wait stays parked");

  assert!(wait.remove(b).is_some());
  assert!(wait.is_empty());
  assert!(wait.take_one().is_none());
}

/// Refreshing a live identity keeps a single registration under it.
#[test]
fn park_refreshes_the_same_identity() {
  let waker = test_waker();
  let mut wait = WaitSet::new();
  let (a, _) = wait.park(WaitId::None, &waker);
  let (again, stale) = wait.park(a, &waker);
  assert_eq!(again, a);
  assert!(stale.is_none());
  assert!(!wait.is_empty());
  assert_eq!(wait.take_one().map(|(id, _)| id), Some(a));
  assert!(wait.is_empty());
}

/// Cancelling one wait removes exactly its own registration.
#[test]
fn cancel_removes_only_its_registration() {
  let waker = test_waker();
  let mut wait = WaitSet::new();
  let (a, _) = wait.park(WaitId::None, &waker);
  let (b, _) = wait.park(WaitId::None, &waker);

  assert!(wait.remove(a).is_some());
  assert!(!wait.is_empty(), "the sibling stays parked");
  assert!(wait.remove(a).is_none(), "a cancelled wait owns nothing");
  assert!(wait.remove(b).is_some());
  assert!(wait.is_empty());
}

/// Draining wakes every waiter, and an old identity never aliases a new park.
#[test]
fn drain_invalidates_old_identity() {
  let waker = test_waker();
  let mut wait = WaitSet::new();
  let (a, _) = wait.park(WaitId::None, &waker);
  let (..) = wait.park(WaitId::None, &waker);

  let mut out_li = Vec::new();
  wait.drain(&mut out_li);
  assert_eq!(out_li.len(), 2);
  assert!(wait.is_empty());

  let (c, _) = wait.park(WaitId::None, &waker);
  let (a2, _) = wait.park(a, &waker);
  assert_ne!(a2, c, "the drained identity never aliases a new park");
  assert!(!wait.is_empty(), "the new park stays registered");
  assert!(wait.remove(a).is_none());
  assert!(wait.remove(c).is_some());
  assert!(wait.remove(a2).is_some());
  assert!(wait.is_empty());
}

/// Sibling of `defer_queue`'s allocator probe: only the measuring thread counts,
/// so parallel tests of the same binary never move the number.
mod alloc_probe {
  use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    thread_local,
  };

  thread_local! {
    /// Whether this thread's allocations are being measured.
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    /// Allocation count recorded on the measured thread.
    static ALLOC_CNT: Cell<usize> = const { Cell::new(0) };
  }

  struct Counting;

  // SAFETY: every method forwards to `System` with the caller's layout unchanged.
  unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
      if COUNTING.try_with(Cell::get).unwrap_or(false) {
        let _ = ALLOC_CNT.try_with(|cnt| cnt.set(cnt.get() + 1));
      }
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

  /// Runs `f` and returns the allocations the calling thread made inside it.
  pub fn probe(f: impl FnOnce()) -> usize {
    ALLOC_CNT.with(|cnt| cnt.set(0));
    COUNTING.with(|flag| flag.set(true));
    f();
    COUNTING.with(|flag| flag.set(false));
    ALLOC_CNT.with(Cell::get)
  }
}

/// Parks `cnt` waits and returns their identities in parking order.
fn park_cnt(wait: &mut WaitSet, waker: &Waker, cnt: usize) -> Vec<WaitId> {
  (0..cnt).map(|_| wait.park(WaitId::None, waker).0).collect()
}

/// Parks `cnt` waits without keeping their identities.
fn park_only(wait: &mut WaitSet, waker: &Waker, cnt: usize) {
  for _ in 0..cnt {
    wait.park(WaitId::None, waker);
  }
}

/// Consecutive hand-offs visit every contested slot at most once.
#[test]
fn take_one_scans_each_contested_slot_once() {
  let waker = test_waker();
  let mut wait = WaitSet::new();
  let parked = park_cnt(&mut wait, &waker, 65);
  assert_eq!(parked.len(), 65);
  assert!(matches!(parked[0], WaitId::One(_)));
  assert!(
    parked[1..].iter().all(|id| matches!(id, WaitId::Key(_))),
    "one inline registration plus 64 contested slots"
  );

  let mut taken = Vec::with_capacity(65);
  let mut expected_scan_lo = 0usize;
  assert_eq!(wait.scan_lo(), expected_scan_lo);
  while let Some((id, _)) = wait.take_one() {
    if matches!(id, WaitId::Key(_)) {
      expected_scan_lo += 1;
    }
    assert_eq!(
      wait.scan_lo(),
      expected_scan_lo,
      "scan_lo advances monotonically past each contested slot"
    );
    taken.push(id);
  }
  assert_eq!(taken.len(), 65);
  assert_eq!(taken, parked, "hand-offs follow the parking order");
  assert_eq!(
    wait.scan_lo(),
    64,
    "every contested slot is inspected exactly once"
  );
  assert!(wait.is_empty());
}

/// A registration that reuses a freed low slot rewinds the scan bound.
#[test]
fn a_low_slot_reregistration_is_taken_again() {
  let waker = test_waker();
  let mut wait = WaitSet::new();
  let parked = park_cnt(&mut wait, &waker, 5);
  // Walk the inline slot and the first three contested slots, moving the bound
  // to the fourth.
  for expected in &parked[..4] {
    assert_eq!(wait.take_one().map(|(id, _)| id), Some(*expected));
  }
  // The next two registrations refill the vacated inline slot and then land on
  // the most recently freed contested slot, below the bound the previous
  // hand-off left behind.
  let inline = wait.park(WaitId::None, &waker).0;
  let low = wait.park(WaitId::None, &waker).0;
  assert!(
    matches!(low, WaitId::Key(key) if key.idx < 3),
    "the free list hands back a slot below the scan bound"
  );
  assert_eq!(wait.take_one().map(|(id, _)| id), Some(inline));
  assert_eq!(wait.take_one().map(|(id, _)| id), Some(low));
  assert_eq!(wait.take_one().map(|(id, _)| id), Some(parked[4]));

  // Every key taken before is gone, so its identity releases nothing.
  for stale in &parked[..4] {
    assert!(wait.remove(*stale).is_none());
  }
  assert!(wait.is_empty());
}

/// Draining resets the scan bound, and a stale identity never aliases a new one.
#[test]
fn drain_resets_the_scan_bound() {
  let waker = test_waker();
  let mut wait = WaitSet::new();
  let parked = park_cnt(&mut wait, &waker, 6);
  let mut out_li = Vec::new();
  wait.drain(&mut out_li);
  assert_eq!(out_li.len(), 6);
  assert_eq!(
    wait.scan_lo(),
    0,
    "a drained table scans from the first slot"
  );
  assert!(wait.is_empty());

  let fresh = park_cnt(&mut wait, &waker, 3);
  let mut taken = Vec::new();
  while let Some((id, _)) = wait.take_one() {
    taken.push(id);
  }
  assert_eq!(taken, fresh);
  assert!(
    wait.take_one().is_none(),
    "an empty table ends without a scan"
  );
  for stale in &parked {
    assert!(wait.remove(*stale).is_none());
  }
}

/// A warmed table drains without allocating, whether it refills every slot, one
/// slot, or none.
#[test]
fn a_warmed_drain_does_not_allocate() {
  let waker = test_waker();
  let mut wait = WaitSet::new();
  let mut out_li = Vec::with_capacity(65);

  // Two warm rounds grow the slab and its generation record to 64 slots.
  for _ in 0..2 {
    park_only(&mut wait, &waker, 65);
    wait.drain(&mut out_li);
    out_li.clear();
  }

  // No parked wait: every drain stays a no-op.
  let empty = alloc_probe::probe(|| {
    for _ in 0..64 {
      wait.drain(&mut out_li);
      out_li.clear();
    }
  });
  assert_eq!(empty, 0, "an empty drain must not allocate");

  // Refilling every contested slot rewrites the whole prefix in place.
  let full = alloc_probe::probe(|| {
    for _ in 0..64 {
      park_only(&mut wait, &waker, 65);
      wait.drain(&mut out_li);
      out_li.clear();
    }
  });
  assert_eq!(full, 0, "a same-size refill must not allocate");

  // Rebuilding a single contested slot rewrites only its record.
  let single = alloc_probe::probe(|| {
    for _ in 0..64 {
      park_only(&mut wait, &waker, 2);
      wait.drain(&mut out_li);
      out_li.clear();
    }
  });
  assert_eq!(single, 0, "a partial rebuild must not allocate");
}
