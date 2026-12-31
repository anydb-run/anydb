//! 10,000-round single-waiter re-entry and empty-queue regression test (`B02`).

use core::{
  cell::Cell,
  future::Future,
  pin::{Pin, pin},
  ptr::null,
  task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
};
use std::rc::Rc;

use hio_sync::Notify;

fn counting_waker() -> (Waker, Rc<Cell<usize>>) {
  fn clone_fn(ptr: *const ()) -> RawWaker {
    // SAFETY: `ptr` came from `Rc::into_raw` and lives for this clone.
    let rc = unsafe { Rc::from_raw(ptr.cast::<Cell<usize>>()) };
    let cloned = Rc::clone(&rc);
    let _ = Rc::into_raw(rc);
    RawWaker::new(Rc::into_raw(cloned).cast(), &VTABLE)
  }
  fn wake_fn(ptr: *const ()) {
    // SAFETY: `ptr` came from `Rc::into_raw` with an owned ref.
    let rc = unsafe { Rc::from_raw(ptr.cast::<Cell<usize>>()) };
    rc.set(rc.get() + 1);
  }
  fn wake_by_ref_fn(ptr: *const ()) {
    // SAFETY: `ptr` points to a live `Cell<usize>`.
    let cell = unsafe { &*ptr.cast::<Cell<usize>>() };
    cell.set(cell.get() + 1);
  }
  fn drop_fn(ptr: *const ()) {
    // SAFETY: `ptr` came from `Rc::into_raw` with an owned ref.
    unsafe {
      drop(Rc::from_raw(ptr.cast::<Cell<usize>>()));
    }
  }
  static VTABLE: RawWakerVTable = RawWakerVTable::new(clone_fn, wake_fn, wake_by_ref_fn, drop_fn);
  let _ = null::<()>();
  let cnt = Rc::new(Cell::new(0_usize));
  let raw = RawWaker::new(Rc::into_raw(Rc::clone(&cnt)).cast(), &VTABLE);
  // SAFETY: `VTABLE` upholds all `RawWaker` ownership rules.
  (unsafe { Waker::from_raw(raw) }, cnt)
}

fn poll_with<F: Future>(fut: Pin<&mut F>, waker: &Waker) -> Poll<F::Output> {
  fut.poll(&mut Context::from_waker(waker))
}

#[test]
fn ten_thousand_round_single_waiter_reentry_and_empty_noop() {
  let notify = Notify::new();
  let mut empty_cx = Context::from_waker(Waker::noop());

  // 10,000 empty broadcasts leave zero stored permits and zero sentinels.
  for _ in 0..10_000 {
    notify.notify_waiter_li();
  }
  {
    let mut probe = pin!(notify.notified());
    assert!(probe.as_mut().poll(&mut empty_cx).is_pending());
  }

  // 10,000 single-waiter broadcast + re-entry cycles: 100% woken, zero lost wakeups.
  let (waker, cnt) = counting_waker();
  for round in 1..=10_000_usize {
    let mut fut = pin!(notify.notified());
    assert!(poll_with(fut.as_mut(), &waker).is_pending());
    notify.notify_waiter_li();
    assert_eq!(cnt.get(), round);
    assert!(matches!(poll_with(fut.as_mut(), &waker), Poll::Ready(())));
  }

  // Re-check empty queue after 10,000 rounds.
  notify.notify_waiter_li();
  {
    let mut probe_after = pin!(notify.notified());
    assert!(probe_after.as_mut().poll(&mut empty_cx).is_pending());
  }
}
