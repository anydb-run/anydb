//! Regression tests for LR2_43: intrusive WaitQueue prevents ticket-reuse ABA and zombie bloat.

use std::{
  cell::Cell,
  future::Future,
  num::NonZeroU16,
  pin::Pin,
  rc::Rc,
  task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
  time::Duration,
};

use auto_conc::{Acquire, Cfg, Hub, Lease, Outcome, Prio, SlotSet};

const VTABLE: RawWakerVTable =
  RawWakerVTable::new(clone_waker, wake_waker, wake_by_ref, drop_waker);

unsafe fn clone_waker(ptr: *const ()) -> RawWaker {
  let typed = ptr.cast::<Cell<usize>>();
  // SAFETY: `ptr` was created by `Rc::into_raw` on a live `Rc<Cell<usize>>`.
  unsafe { Rc::increment_strong_count(typed) };
  RawWaker::new(ptr, &VTABLE)
}

unsafe fn wake_waker(ptr: *const ()) {
  let typed = ptr.cast::<Cell<usize>>();
  // SAFETY: `wake` consumes one strong reference created by `Rc::into_raw`.
  let cnt = unsafe { Rc::from_raw(typed) };
  cnt.set(cnt.get() + 1);
}

unsafe fn wake_by_ref(ptr: *const ()) {
  let typed = ptr.cast::<Cell<usize>>();
  // SAFETY: `ptr` remains live for the duration of `wake_by_ref` and tests run single-threaded.
  let cnt = unsafe { &*typed };
  cnt.set(cnt.get() + 1);
}

unsafe fn drop_waker(ptr: *const ()) {
  let typed = ptr.cast::<Cell<usize>>();
  // SAFETY: `drop` consumes one strong reference created by `Rc::into_raw`.
  drop(unsafe { Rc::from_raw(typed) });
}

fn new_counter() -> (Rc<Cell<usize>>, Waker) {
  let cnt = Rc::new(Cell::new(0));
  let raw = RawWaker::new(Rc::into_raw(cnt.clone()).cast::<()>(), &VTABLE);
  // SAFETY: `VTABLE` maintains the `Rc<Cell<usize>>` refcount on the current thread.
  let waker = unsafe { Waker::from_raw(raw) };
  (cnt, waker)
}

fn poll_once<F: Future>(fut: &mut Pin<Box<F>>, waker: &Waker) -> Poll<F::Output> {
  let mut cx = Context::from_waker(waker);
  fut.as_mut().poll(&mut cx)
}

fn expect_lease(poll: Poll<Acquire<'_>>) -> Lease<'_> {
  match poll {
    Poll::Ready(Acquire::Lease(lease)) => lease,
    other => panic!("expected Ready(Lease), got {other:?}"),
  }
}

fn zero_cfg(max_conc: NonZeroU16) -> Cfg {
  Cfg {
    max_conc,
    probe_step: Duration::ZERO,
    base_cool: Duration::from_millis(40),
    max_cool: Duration::from_millis(400),
    pace_gap: Duration::ZERO,
  }
}

#[test]
fn canceled_mid_retry_ticket_reused_as_new_does_not_invert_priority() {
  let hub = Hub::with_cfg(1, zero_cfg(NonZeroU16::MIN));
  let avoid = SlotSet::new(1);

  // Step 1: Occupy the single slot with task 0.
  let (_, w0) = new_counter();
  let mut f0 = Box::pin(hub.acquire(Prio::New, &avoid));
  let holder = expect_lease(poll_once(&mut f0, &w0));
  assert_eq!(hub.snap().in_flight, 1);

  // Step 2: Enqueue Retry A (ticket 0) and Retry B (ticket 1), then cancel B while A stays queued.
  let (_, wa) = new_counter();
  let mut fa = Box::pin(hub.acquire(Prio::Retry, &avoid));
  assert!(poll_once(&mut fa, &wa).is_pending());

  let (_, wb) = new_counter();
  let mut fb = Box::pin(hub.acquire(Prio::Retry, &avoid));
  assert!(poll_once(&mut fb, &wb).is_pending());
  assert_eq!(hub.snap().queued, 2);

  drop(fb);
  assert_eq!(hub.snap().queued, 1);

  // Step 3: Enqueue New C (reuses ticket 1). It must only belong to the New bucket.
  let (cc, wc) = new_counter();
  let mut fc = Box::pin(hub.acquire(Prio::New, &avoid));
  assert!(poll_once(&mut fc, &wc).is_pending());

  // Step 4: Enqueue Retry D (ticket 2), then cancel Retry A (ticket 0).
  let (cd, wd) = new_counter();
  let mut fd = Box::pin(hub.acquire(Prio::Retry, &avoid));
  assert!(poll_once(&mut fd, &wd).is_pending());
  assert_eq!(hub.snap().queued, 3);

  drop(fa);
  assert_eq!(hub.snap().queued, 2);

  // Releasing task 0 must wake Retry D before New C, with zero cross-priority aliasing.
  holder.settle(Outcome::Ok { tok: 1 });
  assert_eq!(cd.get(), 1, "Retry D must be woken first");
  assert_eq!(cc.get(), 0, "New C must not be woken ahead of Retry D");

  // Polling C before D must still stay pending.
  assert!(poll_once(&mut fc, &wc).is_pending());

  let lease_d = expect_lease(poll_once(&mut fd, &wd));
  assert_eq!(hub.snap().queued, 1);
  lease_d.settle(Outcome::Ok { tok: 1 });

  assert_eq!(cc.get(), 1, "New C must be woken after Retry D settles");
  let lease_c = expect_lease(poll_once(&mut fc, &wc));
  assert_eq!(hub.snap().queued, 0);
  lease_c.settle(Outcome::Ok { tok: 1 });
  assert_eq!(hub.snap().in_flight, 0);
}

#[test]
fn mass_cancel_behind_head_keeps_no_zombies_and_wakes_all_in_order() {
  let hub = Hub::with_cfg(2, zero_cfg(NonZeroU16::MIN.saturating_add(1)));
  let avoid = SlotSet::new(2);

  // Occupy both slots so global max_conc = 2 blocks all queued waiters.
  let (_, wh1) = new_counter();
  let mut fh1 = Box::pin(hub.acquire(Prio::New, &avoid));
  let h1 = expect_lease(poll_once(&mut fh1, &wh1));

  let (_, wh2) = new_counter();
  let mut fh2 = Box::pin(hub.acquire(Prio::New, &avoid));
  let h2 = expect_lease(poll_once(&mut fh2, &wh2));
  assert_eq!(hub.snap().in_flight, 2);

  // Keep head waiter A active while enqueueing and canceling 10,000 waiters behind it.
  let (_, wa) = new_counter();
  let mut fa = Box::pin(hub.acquire(Prio::Retry, &avoid));
  assert!(poll_once(&mut fa, &wa).is_pending());

  let (_, wtmp) = new_counter();
  for _ in 0..10_000 {
    let mut ftmp = Box::pin(hub.acquire(Prio::Retry, &avoid));
    assert!(poll_once(&mut ftmp, &wtmp).is_pending());
    assert_eq!(hub.snap().queued, 2);
    drop(ftmp);
    assert_eq!(hub.snap().queued, 1);
  }

  // Enqueue two waiters per priority tier (Retry, Cont, New), then cancel head A.
  let (c_r1, w_r1) = new_counter();
  let mut f_r1 = Box::pin(hub.acquire(Prio::Retry, &avoid));
  assert!(poll_once(&mut f_r1, &w_r1).is_pending());

  let (c_r2, w_r2) = new_counter();
  let mut f_r2 = Box::pin(hub.acquire(Prio::Retry, &avoid));
  assert!(poll_once(&mut f_r2, &w_r2).is_pending());

  let (c_c1, w_c1) = new_counter();
  let mut f_c1 = Box::pin(hub.acquire(Prio::Cont, &avoid));
  assert!(poll_once(&mut f_c1, &w_c1).is_pending());

  let (c_c2, w_c2) = new_counter();
  let mut f_c2 = Box::pin(hub.acquire(Prio::Cont, &avoid));
  assert!(poll_once(&mut f_c2, &w_c2).is_pending());

  let (c_n1, w_n1) = new_counter();
  let mut f_n1 = Box::pin(hub.acquire(Prio::New, &avoid));
  assert!(poll_once(&mut f_n1, &w_n1).is_pending());

  let (c_n2, w_n2) = new_counter();
  let mut f_n2 = Box::pin(hub.acquire(Prio::New, &avoid));
  assert!(poll_once(&mut f_n2, &w_n2).is_pending());

  assert_eq!(hub.snap().queued, 7);
  drop(fa);
  assert_eq!(hub.snap().queued, 6);

  // Release both holders before polling: if ticket 1 were duplicated in q_li[Retry],
  // `max_wake` (= 2) would be consumed by the duplicate alias and `r2` would miss its wake.
  h1.settle(Outcome::Ok { tok: 1 });
  h2.settle(Outcome::Ok { tok: 1 });
  assert_eq!(c_r1.get(), 1, "Retry r1 must be woken once");
  assert_eq!(
    c_r2.get(),
    1,
    "Retry r2 must not lose wake to zombie tickets"
  );
  assert_eq!(c_c1.get(), 0);
  assert_eq!(c_c2.get(), 0);
  assert_eq!(c_n1.get(), 0);
  assert_eq!(c_n2.get(), 0);

  let l_r1 = expect_lease(poll_once(&mut f_r1, &w_r1));
  let l_r2 = expect_lease(poll_once(&mut f_r2, &w_r2));
  assert_eq!(hub.snap().queued, 4);

  l_r1.settle(Outcome::Ok { tok: 1 });
  l_r2.settle(Outcome::Ok { tok: 1 });
  assert_eq!(c_c1.get(), 1, "Cont c1 must be woken after Retry drains");
  assert_eq!(c_c2.get(), 1, "Cont c2 must be woken after Retry drains");
  assert_eq!(c_n1.get(), 0);
  assert_eq!(c_n2.get(), 0);

  let l_c1 = expect_lease(poll_once(&mut f_c1, &w_c1));
  let l_c2 = expect_lease(poll_once(&mut f_c2, &w_c2));
  assert_eq!(hub.snap().queued, 2);

  l_c1.settle(Outcome::Ok { tok: 1 });
  l_c2.settle(Outcome::Ok { tok: 1 });
  assert_eq!(c_n1.get(), 1, "New n1 must be woken after Cont drains");
  assert_eq!(c_n2.get(), 1, "New n2 must be woken after Cont drains");

  let l_n1 = expect_lease(poll_once(&mut f_n1, &w_n1));
  let l_n2 = expect_lease(poll_once(&mut f_n2, &w_n2));
  assert_eq!(hub.snap().queued, 0);

  l_n1.settle(Outcome::Ok { tok: 1 });
  l_n2.settle(Outcome::Ok { tok: 1 });
  assert_eq!(hub.snap().in_flight, 0);
}
