//! Behavior of the single-core semaphore and notification primitive.
//!
//! Every waker is the shared `support::probe_waker` fixture, so wake, clone and
//! re-entrant callback counts are exact. Each hook runs from a real waker
//! callback, so the tests exercise the re-entrancy that the primitives must
//! survive without `RefCell` aliasing.

pub(crate) use std::{
  cell::Cell,
  future::Future,
  panic::{AssertUnwindSafe, catch_unwind},
  pin::{Pin, pin},
  ptr,
  task::{Context, Poll, Waker},
};

pub(crate) use hio_sync::{
  AcquireFut, ClosedError, Notified, Notify, Semaphore, SemaphorePermit, TryAcquireError,
};

#[path = "../support/mod.rs"]
pub(crate) mod support;

pub(crate) use support::{poll_once, probe_waker};

/// Assertion message when a panic-enabled probe waker did not panic.
#[cfg(panic = "unwind")]
pub(crate) const EXPECT_PANIC_MSG: &str = "the probe waker was expected to panic";

/// One queued notified future together with the waker that drives it.
pub(crate) type NotifiedSlot<'a> = Cell<Option<Pin<Box<Notified<'a>>>>>;

/// One queued acquire future together with the semaphore it waits on.
pub(crate) type AcquireSlot<'a> = Cell<Option<Pin<Box<AcquireFut<'a>>>>>;

/// Assertion message for a hook that failed to register a fresh waiter.
pub(crate) const REGISTER_MSG: &str = "the hook registered a waiter";

/// Expectation message for a single free permit.
pub(crate) const ONE_FREE_MSG: &str = "one permit is free";

/// Expectation message for a split within the held permit count.
pub(crate) const SPLIT_MSG: &str = "split within the held count";

/// Assertion message for a fresh notified future that must register.
pub(crate) const FRESH_NOTIFY_MSG: &str = "a fresh notified future must register";

/// Debug snapshot of a notifier with no permit and no active drain.
pub(crate) const IDLE_NOTIFY: &str =
  "Notify { stored_permit: false, drain_active: false, pending_broadcast: false }";

/// Polls `fut` once with a no-op waker.
pub(crate) fn poll_noop<F: Future>(fut: Pin<&mut F>) -> Poll<F::Output> {
  fut.poll(&mut Context::from_waker(Waker::noop()))
}

// ---------------------------------------------------------------------------
// Re-entrant hook payloads
// ---------------------------------------------------------------------------

/// Adds two permits to the semaphore behind `arg`.
///
/// # Safety
///
/// `arg` must point to a live `Semaphore` that outlives the probe waker.
pub(crate) unsafe fn sem_add_two(arg: *const ()) {
  // SAFETY: the caller guarantees `arg` points to a live semaphore.
  let sem = unsafe { &*arg.cast::<Semaphore>() };
  sem.add_permit(2);
}

/// Adds one permit to the semaphore behind `arg`.
///
/// # Safety
///
/// `arg` must point to a live `Semaphore` that outlives the probe waker.
pub(crate) unsafe fn sem_add_one(arg: *const ()) {
  // SAFETY: the caller guarantees `arg` points to a live semaphore.
  let sem = unsafe { &*arg.cast::<Semaphore>() };
  sem.add_permit(1);
}

/// Context for a hook that registers a fresh `Notified` while a broadcast runs.
pub(crate) struct EnableCtx<'a> {
  /// Notifier under test.
  notify: &'a Notify,
  /// Fresh future the hook registers and hands back to the test.
  slot: NotifiedSlot<'a>,
}

/// Registers a fresh `Notified` on the notifier behind `arg`.
///
/// # Safety
///
/// `arg` must point to a live `EnableCtx` that outlives the probe waker, and
/// the hook must run outside any borrow of its slot.
pub(crate) unsafe fn enable_register(arg: *const ()) {
  // SAFETY: the caller upholds the context contract above.
  let ctx = unsafe { &*arg.cast::<EnableCtx<'_>>() };
  let mut fut = Box::pin(ctx.notify.notified());
  assert!(!fut.as_mut().enable(), "{}", FRESH_NOTIFY_MSG);
  ctx.slot.set(Some(fut));
}

/// Registers a fresh `Notified`, then sends a one-shot notification.
///
/// # Safety
///
/// `arg` must point to a live `EnableCtx` that outlives the probe waker.
pub(crate) unsafe fn enable_then_notify_one(arg: *const ()) {
  // SAFETY: the caller upholds the context contract above.
  let ctx = unsafe { &*arg.cast::<EnableCtx<'_>>() };
  let mut fut = Box::pin(ctx.notify.notified());
  assert!(!fut.as_mut().enable());
  ctx.slot.set(Some(fut));
  ctx.notify.notify_one();
}

/// Registers a fresh `Notified`, then broadcasts again.
///
/// # Safety
///
/// `arg` must point to a live `EnableCtx` that outlives the probe waker.
pub(crate) unsafe fn enable_then_broadcast(arg: *const ()) {
  // SAFETY: the caller upholds the context contract above.
  let ctx = unsafe { &*arg.cast::<EnableCtx<'_>>() };
  let mut fut = Box::pin(ctx.notify.notified());
  assert!(!fut.as_mut().enable());
  ctx.slot.set(Some(fut));
  ctx.notify.notify_waiter_li();
}

/// Context for a hook that drops another queued `Notified`.
pub(crate) struct DropCtx<'a> {
  /// Future the hook drops.
  slot: NotifiedSlot<'a>,
}

/// Drops the future stored in the context behind `arg`.
///
/// # Safety
///
/// `arg` must point to a live `DropCtx` that outlives the probe waker, and the
/// hook must run outside any borrow of its slot.
pub(crate) unsafe fn drop_queued(arg: *const ()) {
  // SAFETY: the caller upholds the context contract above.
  let ctx = unsafe { &*arg.cast::<DropCtx<'_>>() };
  drop(ctx.slot.take());
}

/// Context for a hook that drops another queued acquire future.
pub(crate) struct AcquireDropCtx<'a> {
  /// Future the hook drops.
  slot: AcquireSlot<'a>,
}

/// Drops the acquire future stored in the context behind `arg`.
///
/// # Safety
///
/// `arg` must point to a live `AcquireDropCtx` that outlives the probe waker,
/// and the hook must run outside any borrow of its slot.
pub(crate) unsafe fn drop_sem_queued(arg: *const ()) {
  // SAFETY: the caller upholds the context contract above.
  let ctx = unsafe { &*arg.cast::<AcquireDropCtx<'_>>() };
  drop(ctx.slot.take());
}

/// Sends one notification to the notifier behind `arg`.
///
/// # Safety
///
/// `arg` must point to a live `Notify` that outlives the probe waker.
pub(crate) unsafe fn notify_one_once(arg: *const ()) {
  // SAFETY: the caller guarantees `arg` points to a live notifier.
  let notify = unsafe { &*arg.cast::<Notify>() };
  notify.notify_one();
}

/// Broadcasts on the notifier behind `arg`.
///
/// # Safety
///
/// `arg` must point to a live `Notify` that outlives the probe waker.
pub(crate) unsafe fn broadcast_once(arg: *const ()) {
  // SAFETY: the caller guarantees `arg` points to a live notifier.
  let notify = unsafe { &*arg.cast::<Notify>() };
  notify.notify_waiter_li();
}

/// Registers a fresh `Notified`, then sends two one-shot notifications.
///
/// # Safety
///
/// `arg` must point to a live `EnableCtx` that outlives the probe waker.
pub(crate) unsafe fn enable_then_notify_one_twice(arg: *const ()) {
  // SAFETY: the caller upholds the context contract above.
  let ctx = unsafe { &*arg.cast::<EnableCtx<'_>>() };
  let mut fut = Box::pin(ctx.notify.notified());
  assert!(!fut.as_mut().enable());
  ctx.slot.set(Some(fut));
  ctx.notify.notify_one();
  ctx.notify.notify_one();
}

// ---------------------------------------------------------------------------
// Semaphore
// ---------------------------------------------------------------------------

#[test]
fn sem_fast_path() {
  let sem = Semaphore::new(2);
  assert_eq!(sem.available_permit(), 2);
  assert!(!sem.is_closed());
  let permit = sem.try_acquire(1).expect("one permit is available");
  assert_eq!(permit.cnt(), 1);
  assert_eq!(sem.available_permit(), 1);
  let mut fut = pin!(sem.acquire(1));
  let grant = match poll_noop(fut.as_mut()) {
    Poll::Ready(Ok(permit)) => permit,
    _ => panic!("the free semaphore must grant"),
  };
  assert_eq!(grant.cnt(), 1);
  assert_eq!(sem.available_permit(), 0);
  assert_eq!(sem.try_acquire(1).unwrap_err(), TryAcquireError::NoPermit);
  drop(grant);
  assert_eq!(sem.available_permit(), 1);
  sem.add_permit(5);
  assert_eq!(sem.available_permit(), 6);
  assert_eq!(
    format!("{sem:?}"),
    "Semaphore { permit: 6, closed: false, waiter_cnt: 0 }"
  );
}

#[test]
fn sem_zero_permit() {
  let sem = Semaphore::new(1);
  let zero = sem.try_acquire(0).expect("zero is always available");
  assert_eq!(zero.cnt(), 0);
  drop(zero);
  assert_eq!(sem.available_permit(), 1);
  let mut fut = pin!(sem.acquire(0));
  match poll_noop(fut.as_mut()) {
    Poll::Ready(Ok(permit)) => assert_eq!(permit.cnt(), 0),
    _ => panic!("a zero request must resolve immediately"),
  }
  assert_eq!(sem.available_permit(), 1);
}

#[test]
fn sem_forget() {
  let sem = Semaphore::new(3);
  assert_eq!(sem.forget_permit(2), 2);
  assert_eq!(sem.available_permit(), 1);
  assert_eq!(sem.forget_permit(5), 1);
  assert_eq!(sem.available_permit(), 0);
}

#[test]
fn sem_split_merge_forget() {
  let sem = Semaphore::new(4);
  let mut permit = sem.try_acquire(4).expect("all four permits are free");
  assert_eq!(permit.cnt(), 4);
  let half = permit.split(2).expect(SPLIT_MSG);
  assert_eq!(half.cnt(), 2);
  assert_eq!(permit.cnt(), 2);
  assert!(permit.split(3).is_none(), "cannot split more than held");
  permit.merge(half);
  assert_eq!(permit.cnt(), 4);
  assert_eq!(sem.available_permit(), 0);
  permit.forget();

  let other = Semaphore::new(2);
  let permit = other.try_acquire(2).expect("both permits are free");
  permit.forget();
  assert_eq!(other.available_permit(), 0);
  assert_eq!(other.try_acquire(1).unwrap_err(), TryAcquireError::NoPermit);
}

#[test]
fn sem_partial_completion() {
  let sem = Semaphore::new(1);
  let (waker, probe) = probe_waker();
  let mut fut = pin!(sem.acquire(3));
  assert!(poll_once(fut.as_mut(), &waker).is_pending());
  assert_eq!(
    sem.available_permit(),
    0,
    "the partial grant took the permit"
  );
  sem.add_permit(1);
  assert_eq!(probe.wake_cnt.get(), 0, "a partial grant must not wake");
  assert_eq!(sem.available_permit(), 0);
  sem.add_permit(1);
  assert_eq!(probe.wake_cnt.get(), 1);
  match poll_once(fut.as_mut(), &waker) {
    Poll::Ready(Ok(permit)) => assert_eq!(permit.cnt(), 3),
    _ => panic!("the completed grant was not ready"),
  }
  assert_eq!(sem.available_permit(), 3);
}

#[test]
fn sem_partial_cancel_refund() {
  let sem = Semaphore::new(3);
  let (waker_a, probe_a) = probe_waker();
  let (waker_b, probe_b) = probe_waker();
  let mut fut_a = Box::pin(sem.acquire(5));
  assert!(poll_once(fut_a.as_mut(), &waker_a).is_pending());
  let mut fut_b = pin!(sem.acquire(2));
  assert!(poll_once(fut_b.as_mut(), &waker_b).is_pending());
  assert_eq!(sem.available_permit(), 0);
  // `fut_a` owns a partial grant of three; cancelling it must refund those
  // permits to the next waiter instead of losing them.
  drop(fut_a);
  assert_eq!(probe_a.wake_cnt.get(), 0);
  assert_eq!(probe_b.wake_cnt.get(), 1);
  match poll_once(fut_b.as_mut(), &waker_b) {
    Poll::Ready(Ok(permit)) => assert_eq!(permit.cnt(), 2),
    _ => panic!("the partial refund did not reach the next waiter"),
  }
  assert_eq!(sem.available_permit(), 3);
}

#[test]
fn sem_anti_starvation() {
  let sem = Semaphore::new(1);
  let (waker_big, probe_big) = probe_waker();
  let (waker_small, probe_small) = probe_waker();
  let mut big = pin!(sem.acquire(4));
  assert!(poll_once(big.as_mut(), &waker_big).is_pending());
  let mut small = pin!(sem.acquire(1));
  assert!(poll_once(small.as_mut(), &waker_small).is_pending());
  assert_eq!(
    sem.try_acquire(1).unwrap_err(),
    TryAcquireError::NoPermit,
    "a barging request must not jump the queue"
  );
  sem.add_permit(3);
  assert_eq!(probe_big.wake_cnt.get(), 1);
  assert_eq!(
    probe_small.wake_cnt.get(),
    0,
    "the small request must not starve the large front waiter"
  );
  match poll_once(big.as_mut(), &waker_big) {
    Poll::Ready(Ok(permit)) => assert_eq!(permit.cnt(), 4),
    _ => panic!("the large waiter was not granted"),
  }
  sem.add_permit(1);
  assert_eq!(probe_small.wake_cnt.get(), 1);
  match poll_once(small.as_mut(), &waker_small) {
    Poll::Ready(Ok(permit)) => assert_eq!(permit.cnt(), 1),
    _ => panic!("the small waiter was not granted"),
  }
}

#[test]
fn sem_close_wakes_queued() {
  let sem = Semaphore::new(2);
  let (waker_a, probe_a) = probe_waker();
  let (waker_b, probe_b) = probe_waker();
  let mut fut_a = pin!(sem.acquire(5));
  assert!(poll_once(fut_a.as_mut(), &waker_a).is_pending());
  let mut fut_b = pin!(sem.acquire(1));
  assert!(poll_once(fut_b.as_mut(), &waker_b).is_pending());
  sem.close();
  assert!(sem.is_closed());
  assert_eq!(
    sem.available_permit(),
    2,
    "a close must refund the partial grant"
  );
  assert_eq!(probe_a.wake_cnt.get(), 1);
  assert_eq!(probe_b.wake_cnt.get(), 1);
  assert!(matches!(
    poll_once(fut_a.as_mut(), &waker_a),
    Poll::Ready(Err(ClosedError))
  ));
  assert!(matches!(
    poll_once(fut_b.as_mut(), &waker_b),
    Poll::Ready(Err(ClosedError))
  ));
  assert_eq!(sem.try_acquire(1).unwrap_err(), TryAcquireError::Closed);
  let mut fut_c = pin!(sem.acquire(1));
  assert!(matches!(
    poll_noop(fut_c.as_mut()),
    Poll::Ready(Err(ClosedError))
  ));
  sem.add_permit(1);
  assert_eq!(sem.available_permit(), 3);
  sem.close();
  assert_eq!(sem.available_permit(), 3, "a repeated close is a no-op");
}

#[test]
fn sem_close_granted_resolves() {
  let sem = Semaphore::new(0);
  let (waker, probe) = probe_waker();
  let mut fut = pin!(sem.acquire(1));
  assert!(poll_once(fut.as_mut(), &waker).is_pending());
  sem.add_permit(1);
  assert_eq!(probe.wake_cnt.get(), 1);
  sem.close();
  match poll_once(fut.as_mut(), &waker) {
    Poll::Ready(Ok(permit)) => assert_eq!(permit.cnt(), 1),
    _ => panic!("a grant that predates the close must still resolve"),
  }
  assert_eq!(
    sem.available_permit(),
    1,
    "the released permit returns to the closed semaphore"
  );
}

#[test]
fn sem_cancel_queued() {
  let sem = Semaphore::new(0);
  let (waker, probe) = probe_waker();
  let mut fut = Box::pin(sem.acquire(2));
  assert!(poll_once(fut.as_mut(), &waker).is_pending());
  drop(fut);
  sem.add_permit(2);
  assert_eq!(probe.wake_cnt.get(), 0);
  assert_eq!(sem.available_permit(), 2);
  assert_eq!(
    sem
      .try_acquire(2)
      .expect("the cancelled request left capacity")
      .cnt(),
    2
  );
}

#[test]
fn sem_cancel_granted() {
  let sem = Semaphore::new(0);
  let (waker_a, probe_a) = probe_waker();
  let (waker_b, probe_b) = probe_waker();
  let mut fut_a = Box::pin(sem.acquire(1));
  assert!(poll_once(fut_a.as_mut(), &waker_a).is_pending());
  let mut fut_b = pin!(sem.acquire(1));
  assert!(poll_once(fut_b.as_mut(), &waker_b).is_pending());
  sem.add_permit(1);
  assert_eq!(probe_a.wake_cnt.get(), 1);
  assert_eq!(probe_b.wake_cnt.get(), 0);
  // `fut_a` owns the baton but is cancelled before polling, so the permits
  // must reach `fut_b`.
  drop(fut_a);
  assert_eq!(probe_b.wake_cnt.get(), 1);
  match poll_once(fut_b.as_mut(), &waker_b) {
    Poll::Ready(Ok(permit)) => assert_eq!(permit.cnt(), 1),
    _ => panic!("the cancelled grant was not relayed"),
  }
  assert_eq!(sem.available_permit(), 1);
}

#[test]
fn sem_refresh_release() {
  let sem = Semaphore::new(1);
  let (waker_a, probe_a) = probe_waker();
  let (waker_b, probe_b) = probe_waker();
  let mut fut = pin!(sem.acquire(3));
  assert!(poll_once(fut.as_mut(), &waker_a).is_pending());
  probe_a.drop_hook.set(Some(sem_add_two));
  probe_a.arg.set(ptr::from_ref(&sem).cast::<()>());
  // Replacing the stored waker drops the old one, whose destructor releases two
  // permits and completes this waiter. The re-poll must observe the grant and
  // return the lease instead of stranding the task.
  match poll_once(fut.as_mut(), &waker_b) {
    Poll::Ready(Ok(permit)) => assert_eq!(permit.cnt(), 3),
    _ => panic!("release during waker refresh stranded the permit waiter"),
  }
  assert_eq!(probe_a.wake_cnt.get(), 0);
  assert_eq!(probe_b.wake_cnt.get(), 1);
  assert_eq!(sem.available_permit(), 3);
}

#[test]
fn sem_clone_release() {
  let sem = Semaphore::new(0);
  let (waker, probe) = probe_waker();
  probe.clone_hook.set(Some(sem_add_one));
  probe.arg.set(ptr::from_ref(&sem).cast::<()>());
  let mut fut = pin!(sem.acquire(1));
  // The waker clone releases a permit before the waiter is queued, so the
  // re-check must take it instead of registering a doomed waiter.
  match poll_once(fut.as_mut(), &waker) {
    Poll::Ready(Ok(permit)) => assert_eq!(permit.cnt(), 1),
    _ => panic!("a permit released during the waker clone was ignored"),
  }
  assert_eq!(probe.clone_cnt.get(), 1);
  assert_eq!(probe.wake_cnt.get(), 0);
  assert_eq!(sem.available_permit(), 1);
}

#[cfg(panic = "unwind")]
#[test]
fn sem_wake_panic() {
  let sem = Semaphore::new(0);
  let (waker, probe) = probe_waker();
  probe.panic_on_wake.set(true);
  let mut fut = pin!(sem.acquire(1));
  assert!(poll_once(fut.as_mut(), &waker).is_pending());
  let result = catch_unwind(AssertUnwindSafe(|| sem.add_permit(1)));
  assert!(result.is_err(), "{}", EXPECT_PANIC_MSG);
  // The grant was recorded before the waker ran, so the future still resolves.
  match poll_once(fut.as_mut(), &waker) {
    Poll::Ready(Ok(permit)) => assert_eq!(permit.cnt(), 1),
    _ => panic!("the panic lost the grant"),
  }
  assert_eq!(sem.available_permit(), 1);
}

#[test]
fn sem_split_drop() {
  let sem = Semaphore::new(4);
  let mut permit = sem.try_acquire(4).expect("all permits are free");
  let half = permit.split(2).expect(SPLIT_MSG);
  drop(half);
  assert_eq!(sem.available_permit(), 2);
  drop(permit);
  assert_eq!(sem.available_permit(), 4);
}

#[should_panic(expected = "same semaphore")]
#[test]
fn sem_merge_cross_panics() {
  let sem_a = Semaphore::new(1);
  let sem_b = Semaphore::new(1);
  let mut permit_a = sem_a.try_acquire(1).expect(ONE_FREE_MSG);
  let permit_b = sem_b.try_acquire(1).expect(ONE_FREE_MSG);
  permit_a.merge(permit_b);
}

#[test]
fn sem_cancel_granted_closed() {
  let sem = Semaphore::new(0);
  let (waker, probe) = probe_waker();
  // The future is dropped before completion, so it cannot use `pin!`.
  let mut fut = Box::pin(sem.acquire(1));
  assert!(poll_once(fut.as_mut(), &waker).is_pending());
  sem.add_permit(1);
  assert_eq!(probe.wake_cnt.get(), 1);
  sem.close();
  // The grant predates the close, so cancelling it returns the permit through
  // the closed path without waking a closed waiter.
  drop(fut);
  assert_eq!(sem.available_permit(), 1);
  assert!(sem.is_closed());
}

#[test]
fn sem_close_reenter_drop() {
  let sem = Semaphore::new(0);
  let (waker_a, probe_a) = probe_waker();
  let (waker_b, _probe_b) = probe_waker();
  let mut fut_a = pin!(sem.acquire(1));
  let mut fut_b = Box::pin(sem.acquire(1));
  assert!(poll_once(fut_a.as_mut(), &waker_a).is_pending());
  assert!(poll_once(fut_b.as_mut(), &waker_b).is_pending());
  let ctx = AcquireDropCtx {
    slot: Cell::new(Some(fut_b)),
  };
  probe_a.wake_hook.set(Some(drop_sem_queued));
  probe_a.arg.set(ptr::from_ref(&ctx).cast::<()>());
  // The wake callback cancels the second waiter while the drain owns the
  // chain, so the per-pop count and the drop decrement must balance.
  sem.close();
  assert_eq!(probe_a.wake_cnt.get(), 1);
  assert!(ctx.slot.take().is_none());
  assert!(matches!(
    poll_once(fut_a.as_mut(), &waker_a),
    Poll::Ready(Err(ClosedError))
  ));
  assert_eq!(sem.available_permit(), 0);
  sem.close();
  assert_eq!(
    format!("{sem:?}"),
    "Semaphore { permit: 0, closed: true, waiter_cnt: 0 }"
  );
}

#[cfg(panic = "unwind")]
#[test]
fn sem_close_panic_resume() {
  let sem = Semaphore::new(0);
  let (waker_a, probe_a) = probe_waker();
  let (waker_b, probe_b) = probe_waker();
  probe_a.panic_on_wake.set(true);
  let mut fut_a = pin!(sem.acquire(1));
  let mut fut_b = pin!(sem.acquire(1));
  assert!(poll_once(fut_a.as_mut(), &waker_a).is_pending());
  assert!(poll_once(fut_b.as_mut(), &waker_b).is_pending());
  let result = catch_unwind(AssertUnwindSafe(|| sem.close()));
  assert!(result.is_err(), "{}", EXPECT_PANIC_MSG);
  assert!(sem.is_closed());
  assert!(matches!(
    poll_once(fut_a.as_mut(), &waker_a),
    Poll::Ready(Err(ClosedError))
  ));
  // The first waiter was marked closed before its waker panicked; the second
  // is still queued, and a resumed close drains and wakes it.
  sem.close();
  assert_eq!(probe_b.wake_cnt.get(), 1);
  assert!(matches!(
    poll_once(fut_b.as_mut(), &waker_b),
    Poll::Ready(Err(ClosedError))
  ));
  assert_eq!(sem.available_permit(), 0);
}

// ---------------------------------------------------------------------------
// Notify
// ---------------------------------------------------------------------------

mod part2;
