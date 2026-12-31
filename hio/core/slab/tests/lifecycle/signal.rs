//! Unit tests covering [`hio_slab::SignalTable`] slot lifecycle, arm refcounts, and waker handling.

use core::{
  cell::Cell,
  task::{RawWaker, RawWakerVTable, Waker},
};
use std::rc::Rc;

use hio_slab::{SignalPoll, SignalTable};
use hio_trait::{SignalKind, SignalSet};

unsafe fn rw_clone(ptr: *const ()) -> RawWaker {
  // SAFETY: `ptr` was produced by `Rc::into_raw` on `Rc<Cell<usize>>`.
  unsafe { Rc::increment_strong_count(ptr.cast::<Cell<usize>>()) };
  RawWaker::new(ptr, &VTABLE)
}

unsafe fn rw_wake(ptr: *const ()) {
  // SAFETY: `ptr` was produced by `Rc::into_raw` and owns one strong reference.
  let rc = unsafe { Rc::from_raw(ptr.cast::<Cell<usize>>()) };
  rc.set(rc.get() + 1);
}

unsafe fn rw_wake_ref(ptr: *const ()) {
  // SAFETY: `ptr` points to a live `Cell<usize>` whose strong count >= 1.
  let cell = unsafe { &*ptr.cast::<Cell<usize>>() };
  cell.set(cell.get() + 1);
}

unsafe fn rw_drop(ptr: *const ()) {
  // SAFETY: `ptr` was produced by `Rc::into_raw` and owns one strong reference.
  drop(unsafe { Rc::from_raw(ptr.cast::<Cell<usize>>()) });
}

static VTABLE: RawWakerVTable = RawWakerVTable::new(rw_clone, rw_wake, rw_wake_ref, rw_drop);

fn count_waker() -> (Rc<Cell<usize>>, Waker) {
  let c = Rc::new(Cell::new(0));
  let ptr = Rc::into_raw(Rc::clone(&c)).cast::<()>();
  // SAFETY: `VTABLE` upholds `Rc<Cell<usize>>` reference counting cleanly.
  let w = unsafe { Waker::from_raw(RawWaker::new(ptr, &VTABLE)) };
  (c, w)
}

#[test]
fn open_release_refcount_and_generation_guard() {
  let mut tbl = SignalTable::<i32>::new();
  let set_ab = SignalSet::INTERRUPT.with(SignalKind::Terminate);
  let set_b = SignalSet::EMPTY.with(SignalKind::Terminate);

  assert_eq!(tbl.unarmed_subset(set_ab), set_ab);
  let key_a = tbl.open(set_ab);
  assert_eq!(tbl.armed_set(), set_ab);
  assert_eq!(tbl.unarmed_subset(set_ab), SignalSet::EMPTY);

  let key_b = tbl.open(set_b);
  assert_ne!(key_a.idx, key_b.idx);

  // Release first handle: only `Interrupt` drops to zero; `Terminate` stays armed by `key_b`.
  let (zero_a, stale_a) = tbl.release(key_a);
  assert_eq!(zero_a, SignalSet::INTERRUPT);
  assert!(stale_a.is_none());
  assert_eq!(tbl.armed_set(), set_b);

  // Releasing again with the stale key is a no-op; reusing the freed slot gets a fresh gen.
  let (zero_dup, _) = tbl.release(key_a);
  assert_eq!(zero_dup, SignalSet::EMPTY);
  let key_c = tbl.open(SignalSet::INTERRUPT);
  assert_eq!(key_c.idx, key_a.idx);
  assert_ne!(key_c.r#gen, key_a.r#gen);

  let (_, wk) = count_waker();
  assert!(matches!(
    tbl.poll_next(key_a, &wk),
    (SignalPoll::Closed, None)
  ));

  let mut waker_li = Vec::new();
  let remaining = tbl.close_all(&mut waker_li);
  assert_eq!(remaining, set_ab);
  assert_eq!(tbl.armed_set(), SignalSet::EMPTY);
  assert!(matches!(
    tbl.poll_next(key_b, &wk),
    (SignalPoll::Closed, None)
  ));
}

#[test]
fn close_all_then_reopen_retires_old_keys() {
  let mut tbl = SignalTable::<i32>::new();
  let old = tbl.open(SignalSet::INTERRUPT);
  let mut waker_li = Vec::new();
  tbl.close_all(&mut waker_li);
  let (_, waker) = count_waker();
  assert!(matches!(
    tbl.poll_next(old, &waker),
    (SignalPoll::Closed, None)
  ));
  // The reused slot must not answer for the pre-shutdown key.
  let fresh = tbl.open(SignalSet::INTERRUPT);
  assert_eq!(fresh.idx, old.idx);
  assert!(matches!(
    tbl.poll_next(old, &waker),
    (SignalPoll::Closed, None)
  ));
  assert!(matches!(
    tbl.poll_next(fresh, &waker),
    (SignalPoll::Pending, None)
  ));
}

#[test]
fn deliver_signal_error_precedence_and_waker_replacement() {
  let mut tbl = SignalTable::<i32>::new();
  let set = SignalSet::INTERRUPT.with(SignalKind::Hangup);
  let key = tbl.open(set);

  let (c1, w1) = count_waker();
  let (c2, w2) = count_waker();

  // First poll installs `w1`; polling again with `w1` keeps it without churn.
  assert!(matches!(
    tbl.poll_next(key, &w1),
    (SignalPoll::Pending, None)
  ));
  assert!(matches!(
    tbl.poll_next(key, &w1),
    (SignalPoll::Pending, None)
  ));

  // Polling with a different waker returns stale `w1` for out-of-lock drop.
  let (poll, stale) = tbl.poll_next(key, &w2);
  assert!(matches!(poll, SignalPoll::Pending));
  assert!(stale.as_ref().is_some_and(|old| old.will_wake(&w1)));

  // Injecting non-overwriting errors keeps the first fault; pending signal drains before err.
  let mut waker_li = Vec::new();
  tbl.deliver_signal(SignalKind::Hangup, &mut waker_li);
  tbl.deliver_err(SignalKind::Hangup, 11, false, &mut waker_li);
  tbl.deliver_err(SignalKind::Hangup, 22, false, &mut waker_li);
  assert_eq!(waker_li.len(), 1);
  waker_li.drain(..).for_each(Waker::wake);
  assert_eq!(c1.get(), 0);
  assert_eq!(c2.get(), 1);

  assert!(matches!(
    tbl.poll_next(key, &w2),
    (SignalPoll::Ready(SignalKind::Hangup), None)
  ));
  assert!(matches!(
    tbl.poll_next(key, &w2),
    (SignalPoll::Err(11), None)
  ));

  // Overwriting mode replaces earlier error; clear_waker only clears matching waker.
  assert!(matches!(
    tbl.poll_next(key, &w1),
    (SignalPoll::Pending, None)
  ));
  assert!(tbl.clear_waker(key, &w2).is_none());
  assert!(tbl.clear_waker(key, &w1).is_some());

  tbl.deliver_err(SignalKind::Interrupt, 1, true, &mut waker_li);
  tbl.deliver_err(SignalKind::Interrupt, 2, true, &mut waker_li);
  assert!(matches!(
    tbl.poll_next(key, &w1),
    (SignalPoll::Err(2), None)
  ));
}
