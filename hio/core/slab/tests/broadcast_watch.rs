//! Unit tests for `BroadcastWatchTable` (`CG1_10`).

use core::{
  cell::Cell,
  ptr,
  task::{RawWaker, RawWakerVTable, Waker},
};
use std::rc::Rc;

use hio_slab::{BroadcastWatchTable, DirtyPoll, GenPoll, ReadyKey, wait::WaitId};

fn count_waker(hits: &Rc<Cell<usize>>) -> Waker {
  static VTABLE: RawWakerVTable = RawWakerVTable::new(clone_w, wake_w, wake_ref_w, drop_w);

  unsafe fn clone_w(ptr: *const ()) -> RawWaker {
    // SAFETY: `ptr` comes from `Rc::into_raw` on `Rc<Cell<usize>>`.
    let rc = unsafe { Rc::from_raw(ptr.cast::<Cell<usize>>()) };
    let cloned = Rc::clone(&rc);
    let _ = Rc::into_raw(rc);
    RawWaker::new(Rc::into_raw(cloned).cast(), &VTABLE)
  }

  unsafe fn wake_w(ptr: *const ()) {
    // SAFETY: `ptr` comes from `Rc::into_raw` on `Rc<Cell<usize>>`.
    let rc = unsafe { Rc::from_raw(ptr.cast::<Cell<usize>>()) };
    rc.set(rc.get() + 1);
  }

  unsafe fn wake_ref_w(ptr: *const ()) {
    // SAFETY: `ptr` is a live `Rc<Cell<usize>>` raw pointer.
    let cell = unsafe { &*ptr.cast::<Cell<usize>>() };
    cell.set(cell.get() + 1);
  }

  unsafe fn drop_w(ptr: *const ()) {
    // SAFETY: `ptr` comes from `Rc::into_raw` on `Rc<Cell<usize>>`.
    drop(unsafe { Rc::from_raw(ptr.cast::<Cell<usize>>()) });
  }

  let raw = Rc::into_raw(Rc::clone(hits)).cast();
  // SAFETY: `VTABLE` fulfills every `RawWaker` ownership and wake contract.
  unsafe { Waker::from_raw(RawWaker::new(raw, &VTABLE)) }
}

#[test]
fn dirty_gen_overflow_and_cancel_roundtrip() {
  let mut table = BroadcastWatchTable::new();
  assert!(table.is_empty());

  let k1 = table.alloc(false, 0);
  let k2 = table.alloc(true, 0);
  assert!(!table.is_empty());

  let hit1 = Rc::new(Cell::new(0));
  let hit2 = Rc::new(Cell::new(0));
  let w1 = count_waker(&hit1);
  let w2 = count_waker(&hit2);

  // k1 is clean -> parks; k2 is dirty -> immediate ready without parking.
  let id1 = match table.take_dirty_or_park(k1, WaitId::None, &w1) {
    DirtyPoll::Parked(id, None) => id,
    _ => panic!("expected clean slot to park"),
  };
  assert!(matches!(
    table.take_dirty_or_park(k2, WaitId::None, &w2),
    DirtyPoll::Dirty
  ));

  // Cancel k1 waiter cleanly.
  assert!(table.cancel(k1, id1).is_some());

  // Re-park both and broadcast dirty + overflow.
  let id1b = match table.take_dirty_or_park(k1, WaitId::None, &w1) {
    DirtyPoll::Parked(id, None) => id,
    _ => panic!("expected park"),
  };
  let mut waker_li = Vec::new();
  table.broadcast_dirty(true, &mut waker_li);
  assert_eq!(waker_li.len(), 1);
  waker_li.pop().expect("waker").wake();
  assert_eq!(hit1.get(), 1);
  assert!(table.cancel(k1, id1b).is_none());

  // Stamp/error mode used by kqueue.
  assert!(matches!(
    table.poll_gen_or_park(k2, 0, WaitId::None, &w2),
    Some(GenPoll::Parked(_, None))
  ));
  table.broadcast_stamp_or_err(None, &mut waker_li);
  assert_eq!(waker_li.len(), 1);
  waker_li.clear();
  assert_eq!(table.stamp(k2), Some(1));
  assert!(matches!(
    table.poll_gen_or_park(k2, 0, WaitId::None, &w2),
    Some(GenPoll::Changed)
  ));

  table.broadcast_stamp_or_err(Some(5), &mut waker_li);
  assert!(matches!(
    table.poll_gen_or_park(k2, 1, WaitId::None, &w2),
    Some(GenPoll::Err(5))
  ));

  // Commit monotonic stamp and clean removal.
  table.commit_stamp(k2, 4);
  assert_eq!(table.stamp(k2), Some(4));
  table.commit_stamp(k2, 2);
  assert_eq!(table.stamp(k2), Some(4));

  assert!(table.remove(k1, &mut waker_li));
  assert!(table.remove(k2, &mut waker_li));
  assert!(!table.remove(k2, &mut waker_li));
  assert!(matches!(
    table.take_dirty_or_park(k1, WaitId::None, &w1),
    DirtyPoll::Closed
  ));
  assert!(
    ptr::eq(
      &ReadyKey::decode(k1.encode()),
      &ReadyKey::decode(k1.encode())
    ) || k1 == ReadyKey::decode(k1.encode())
  );
  assert!(table.is_empty());
}
