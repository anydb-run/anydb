//! Dense slot table: intrusive free-list reuse, stale handles and reset.

use std::{
  cell::Cell,
  panic::{AssertUnwindSafe, catch_unwind},
};

use hio_slab::Slab;

thread_local! {
  /// Arms the next `PanicOnDrop` destructor on this test thread.
  static DROP_ARMED: Cell<bool> = const { Cell::new(false) };
}

struct PanicOnDrop;

impl Drop for PanicOnDrop {
  fn drop(&mut self) {
    DROP_ARMED.with(|armed| {
      if armed.replace(false) {
        panic!("destructor panic");
      }
    });
  }
}

#[test]
fn insert_resolves_and_remove_releases() {
  let mut slab = Slab::new();
  let first = slab.insert(10u32);
  let second = slab.insert(20u32);
  assert_eq!((first, second), (0, 1));
  assert_eq!(slab.len(), 2);
  assert_eq!(slab.slot_cnt(), 2);
  assert!(!slab.is_empty());
  assert_eq!(slab.get(first), Some(&10));
  *slab.get_mut(second).expect("a live index must resolve") = 21;
  assert_eq!(slab.get(second), Some(&21));

  assert_eq!(slab.remove(second), Some(21));
  assert_eq!(slab.len(), 1);
  assert_eq!(slab.get(second), None, "a released index must not resolve");
  assert_eq!(slab.remove(second), None, "a release happens once");
  assert_eq!(slab.get_mut(second), None);
}

#[test]
fn free_list_reuses_the_most_recent_hole_first() {
  let mut slab = Slab::new();
  let first = slab.insert(1u8);
  let second = slab.insert(2u8);
  let third = slab.insert(3u8);
  for idx in [first, second, third] {
    assert!(slab.remove(idx).is_some());
  }
  assert_eq!(slab.len(), 0);
  assert_eq!(slab.slot_cnt(), 3, "a hole keeps its slot allocated");

  // Every hole is threaded through the vacant entries, so reuse walks the
  // free list in LIFO order instead of growing the table.
  assert_eq!(slab.insert(4u8), third);
  assert_eq!(slab.insert(5u8), second);
  assert_eq!(slab.insert(6u8), first);
  assert_eq!(slab.slot_cnt(), 3);
}

#[test]
fn out_of_range_and_released_indexes_change_nothing() {
  let mut slab = Slab::<u8>::new();
  let idx = slab.insert(7);
  assert_eq!(slab.get(u32::MAX), None);
  assert_eq!(slab.get_mut(u32::MAX), None);
  assert_eq!(slab.remove(u32::MAX), None);
  assert_eq!(slab.remove(idx), Some(7));
  assert_eq!(slab.remove(u32::MAX), None);
  assert_eq!(slab.len(), 0);
  assert_eq!(slab.slot_cnt(), 1);
}

#[test]
fn clear_restarts_at_zero_and_invalidates_every_index() {
  let mut slab = Slab::new();
  let old = slab.insert(9u32);
  slab.insert(10u32);
  slab.clear();
  assert!(slab.is_empty());
  assert_eq!(slab.slot_cnt(), 0);
  assert_eq!(slab.get(old), None);

  let fresh = slab.insert(11u32);
  assert_eq!(fresh, 0, "the table restarts from the first index");
  assert_eq!(slab.get(fresh), Some(&11));
}

#[test]
fn clear_survives_a_panicking_destructor_and_reuses_index_zero() {
  let mut slab = Slab::new();
  let hole = slab.insert(PanicOnDrop);
  slab.insert(PanicOnDrop);
  assert!(slab.remove(hole).is_some(), "free_head now names slot zero");

  DROP_ARMED.with(|armed| armed.set(true));
  let caught = catch_unwind(AssertUnwindSafe(|| slab.clear()));
  assert!(caught.is_err(), "clear must propagate the destructor panic");
  assert_eq!(slab.slot_cnt(), 0, "the table is empty after the panic");

  let fresh = slab.insert(PanicOnDrop);
  assert_eq!(fresh, 0, "the reset cursors keep the next insert in bounds");
  assert!(slab.get(fresh).is_some());
}

#[test]
fn with_capacity_and_drain_vec_yield_only_live_values_and_reset() {
  let mut slab = Slab::with_capacity(8);
  let a = slab.insert(10u32);
  let b = slab.insert(20u32);
  let c = slab.insert(30u32);
  assert_eq!(slab.remove(b), Some(20));

  let drained = slab.drain_vec();
  assert_eq!(drained, vec![10, 30]);
  assert!(slab.is_empty());
  assert_eq!(slab.slot_cnt(), 0);
  assert_eq!(slab.get(a), None);
  assert_eq!(slab.get(c), None);

  assert_eq!(slab.insert(40), 0);
}
