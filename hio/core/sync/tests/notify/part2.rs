use super::*;

#[test]
fn notify_stored_permit() {
  let notify = Notify::new();
  assert_eq!(format!("{notify:?}"), IDLE_NOTIFY);
  // A notification sent before the first poll must not be lost.
  notify.notify_one();
  let mut fut = pin!(notify.notified());
  assert!(matches!(poll_noop(fut.as_mut()), Poll::Ready(())));
  let mut fut = pin!(notify.notified());
  assert!(poll_noop(fut.as_mut()).is_pending());
}

#[test]
fn notify_one_wakes_front() {
  let notify = Notify::new();
  let (waker_a, probe_a) = probe_waker();
  let (waker_b, probe_b) = probe_waker();
  let mut fut_a = pin!(notify.notified());
  let mut fut_b = pin!(notify.notified());
  assert!(poll_once(fut_a.as_mut(), &waker_a).is_pending());
  assert!(poll_once(fut_b.as_mut(), &waker_b).is_pending());
  notify.notify_one();
  assert_eq!(probe_a.wake_cnt.get(), 1);
  assert_eq!(probe_b.wake_cnt.get(), 0);
  assert!(matches!(
    poll_once(fut_a.as_mut(), &waker_a),
    Poll::Ready(())
  ));
  notify.notify_one();
  assert_eq!(probe_b.wake_cnt.get(), 1);
  assert!(matches!(
    poll_once(fut_b.as_mut(), &waker_b),
    Poll::Ready(())
  ));
}

#[test]
fn notify_enable_preregister() {
  let notify = Notify::new();
  let mut fut = pin!(notify.notified());
  assert!(!fut.as_mut().enable(), "{}", FRESH_NOTIFY_MSG);
  notify.notify_one();
  let (waker, probe) = probe_waker();
  assert!(matches!(poll_once(fut.as_mut(), &waker), Poll::Ready(())));
  assert_eq!(probe.wake_cnt.get(), 0, "enable registered no waker");
}

#[test]
fn notify_enable_relay() {
  let notify = Notify::new();
  notify.notify_one();
  let mut fut = Box::pin(notify.notified());
  assert!(
    fut.as_mut().enable(),
    "enable must consume the stored notification"
  );
  // Dropping without polling relays the one-shot permit to the next waiter.
  drop(fut);
  let mut fut = pin!(notify.notified());
  assert!(matches!(poll_noop(fut.as_mut()), Poll::Ready(())));
  let mut fut = pin!(notify.notified());
  assert!(poll_noop(fut.as_mut()).is_pending());
}

#[test]
fn notify_cancel_notified_one_relay() {
  let notify = Notify::new();
  let (waker_a, probe_a) = probe_waker();
  let (waker_b, probe_b) = probe_waker();
  let mut fut_a = Box::pin(notify.notified());
  let mut fut_b = pin!(notify.notified());
  assert!(poll_once(fut_a.as_mut(), &waker_a).is_pending());
  assert!(poll_once(fut_b.as_mut(), &waker_b).is_pending());
  notify.notify_one();
  assert_eq!(probe_a.wake_cnt.get(), 1);
  drop(fut_a);
  assert_eq!(
    probe_b.wake_cnt.get(),
    1,
    "a cancelled one-shot notification must relay"
  );
  assert!(matches!(
    poll_once(fut_b.as_mut(), &waker_b),
    Poll::Ready(())
  ));
}

#[test]
fn notify_broadcast() {
  let notify = Notify::new();
  let mut slot_li = Vec::new();
  for _ in 0..3 {
    let (waker, probe) = probe_waker();
    let mut fut = Box::pin(notify.notified());
    assert!(poll_once(fut.as_mut(), &waker).is_pending());
    slot_li.push((fut, waker, probe));
  }
  notify.notify_waiter_li();
  for (_, _, probe) in &slot_li {
    assert_eq!(probe.wake_cnt.get(), 1);
  }
  for (fut, waker, _) in &mut slot_li {
    assert!(matches!(poll_once(fut.as_mut(), waker), Poll::Ready(())));
  }
  // A broadcast must not leave a one-shot permit behind.
  let mut fresh = pin!(notify.notified());
  assert!(poll_noop(fresh.as_mut()).is_pending());
}

#[test]
fn notify_broadcast_empty() {
  let notify = Notify::new();
  notify.notify_waiter_li();
  let mut fut = pin!(notify.notified());
  assert!(
    poll_noop(fut.as_mut()).is_pending(),
    "an empty broadcast must not store a permit"
  );
}

#[test]
fn notify_broadcast_cancel_all() {
  let notify = Notify::new();
  let (waker_a, _probe_a) = probe_waker();
  let (waker_b, _probe_b) = probe_waker();
  let mut fut_a = Box::pin(notify.notified());
  let mut fut_b = Box::pin(notify.notified());
  assert!(poll_once(fut_a.as_mut(), &waker_a).is_pending());
  assert!(poll_once(fut_b.as_mut(), &waker_b).is_pending());
  notify.notify_waiter_li();
  // Dropping broadcast-notified futures must not relay a one-shot permit.
  drop(fut_a);
  drop(fut_b);
  let mut fresh = pin!(notify.notified());
  assert!(poll_noop(fresh.as_mut()).is_pending());
}

#[test]
fn notify_reenter_enable() {
  let notify = Notify::new();
  let (waker, probe) = probe_waker();
  let mut fut = pin!(notify.notified());
  assert!(poll_once(fut.as_mut(), &waker).is_pending());
  let ctx = EnableCtx {
    notify: &notify,
    slot: Cell::new(None),
  };
  probe.wake_hook.set(Some(enable_register));
  probe.arg.set(ptr::from_ref(&ctx).cast::<()>());
  notify.notify_waiter_li();
  assert_eq!(probe.wake_cnt.get(), 1);
  let mut fresh = ctx.slot.take().expect(REGISTER_MSG);
  // The waiter landed behind the drain sentinel, so the next one-shot reaches
  // it instead of being consumed by the finished broadcast.
  notify.notify_one();
  assert!(matches!(poll_noop(fresh.as_mut()), Poll::Ready(())));
  assert!(matches!(poll_once(fut.as_mut(), &waker), Poll::Ready(())));
}

#[test]
fn notify_reenter_drop() {
  let notify = Notify::new();
  let (waker_a, probe_a) = probe_waker();
  let (waker_b, probe_b) = probe_waker();
  let mut fut_a = pin!(notify.notified());
  let mut fut_b = Box::pin(notify.notified());
  assert!(poll_once(fut_a.as_mut(), &waker_a).is_pending());
  assert!(poll_once(fut_b.as_mut(), &waker_b).is_pending());
  let ctx = DropCtx {
    slot: Cell::new(Some(fut_b)),
  };
  probe_a.wake_hook.set(Some(drop_queued));
  probe_a.arg.set(ptr::from_ref(&ctx).cast::<()>());
  notify.notify_waiter_li();
  assert_eq!(probe_a.wake_cnt.get(), 1);
  assert_eq!(
    probe_b.wake_cnt.get(),
    0,
    "a waiter dropped from the drain must not wake"
  );
  assert!(ctx.slot.take().is_none());
  assert!(matches!(
    poll_once(fut_a.as_mut(), &waker_a),
    Poll::Ready(())
  ));
  let mut fresh = pin!(notify.notified());
  assert!(poll_noop(fresh.as_mut()).is_pending());
}

#[test]
fn notify_reenter_notify_one() {
  let notify = Notify::new();
  let (waker, probe) = probe_waker();
  let mut fut = pin!(notify.notified());
  assert!(poll_once(fut.as_mut(), &waker).is_pending());
  let ctx = EnableCtx {
    notify: &notify,
    slot: Cell::new(None),
  };
  probe.wake_hook.set(Some(enable_then_notify_one));
  probe.arg.set(ptr::from_ref(&ctx).cast::<()>());
  notify.notify_waiter_li();
  assert_eq!(probe.wake_cnt.get(), 1);
  let mut fresh = ctx.slot.take().expect(REGISTER_MSG);
  // `notify_one` ran during the drain and only stored its permit, so the
  // post-sentinel waiter must receive it once the cursor is gone.
  assert!(matches!(poll_noop(fresh.as_mut()), Poll::Ready(())));
  assert!(matches!(poll_once(fut.as_mut(), &waker), Poll::Ready(())));
  let mut pending = pin!(notify.notified());
  assert!(poll_noop(pending.as_mut()).is_pending());
}

#[test]
fn notify_reenter_broadcast() {
  let notify = Notify::new();
  let (waker, probe) = probe_waker();
  let mut fut = pin!(notify.notified());
  assert!(poll_once(fut.as_mut(), &waker).is_pending());
  let ctx = EnableCtx {
    notify: &notify,
    slot: Cell::new(None),
  };
  probe.wake_hook.set(Some(enable_then_broadcast));
  probe.arg.set(ptr::from_ref(&ctx).cast::<()>());
  // The nested broadcast must terminate and still deliver to the waiter
  // registered behind the first sentinel.
  notify.notify_waiter_li();
  assert_eq!(probe.wake_cnt.get(), 1);
  let mut fresh = ctx.slot.take().expect(REGISTER_MSG);
  assert!(matches!(poll_noop(fresh.as_mut()), Poll::Ready(())));
  assert!(matches!(poll_once(fut.as_mut(), &waker), Poll::Ready(())));
  let mut pending = pin!(notify.notified());
  assert!(poll_noop(pending.as_mut()).is_pending());
}

#[test]
fn notify_stored_survives_broadcast() {
  let notify = Notify::new();
  notify.notify_one();
  notify.notify_waiter_li();
  // A broadcast neither consumes nor creates a one-shot permit, so the permit
  // stored before it must still satisfy exactly one later poll.
  let mut fut = pin!(notify.notified());
  assert!(matches!(poll_noop(fut.as_mut()), Poll::Ready(())));
  let mut next = pin!(notify.notified());
  assert!(poll_noop(next.as_mut()).is_pending());
}

#[test]
fn notify_reenter_notify_one_with_queued() {
  let notify = Notify::new();
  let (waker_a, probe_a) = probe_waker();
  let (waker_b, probe_b) = probe_waker();
  let mut fut_a = pin!(notify.notified());
  let mut fut_b = pin!(notify.notified());
  assert!(poll_once(fut_a.as_mut(), &waker_a).is_pending());
  assert!(poll_once(fut_b.as_mut(), &waker_b).is_pending());
  probe_a.wake_hook.set(Some(notify_one_once));
  probe_a.arg.set(ptr::from_ref(&notify).cast::<()>());
  notify.notify_waiter_li();
  // The one-shot fired while the drain still owned the chain, and the drain
  // woke both waiters; the stored permit must survive for a later poll.
  assert_eq!(probe_a.wake_cnt.get(), 1);
  assert_eq!(probe_b.wake_cnt.get(), 1);
  assert!(matches!(
    poll_once(fut_a.as_mut(), &waker_a),
    Poll::Ready(())
  ));
  assert!(matches!(
    poll_once(fut_b.as_mut(), &waker_b),
    Poll::Ready(())
  ));
  let mut fresh = pin!(notify.notified());
  assert!(matches!(poll_noop(fresh.as_mut()), Poll::Ready(())));
  let mut next = pin!(notify.notified());
  assert!(poll_noop(next.as_mut()).is_pending());
}

#[test]
fn notify_reenter_notify_one_twice() {
  let notify = Notify::new();
  let (waker, probe) = probe_waker();
  let mut fut = pin!(notify.notified());
  assert!(poll_once(fut.as_mut(), &waker).is_pending());
  let ctx = EnableCtx {
    notify: &notify,
    slot: Cell::new(None),
  };
  probe.wake_hook.set(Some(enable_then_notify_one_twice));
  probe.arg.set(ptr::from_ref(&ctx).cast::<()>());
  notify.notify_waiter_li();
  let mut fresh = ctx.slot.take().expect(REGISTER_MSG);
  assert!(matches!(poll_noop(fresh.as_mut()), Poll::Ready(())));
  // Two one-shot calls during the drain collapse into the single stored permit.
  let mut next = pin!(notify.notified());
  assert!(poll_noop(next.as_mut()).is_pending());
}

#[cfg(panic = "unwind")]
#[test]
fn notify_wake_panic() {
  let notify = Notify::new();
  let (waker_a, probe_a) = probe_waker();
  let (waker_b, probe_b) = probe_waker();
  probe_a.panic_on_wake.set(true);
  let mut fut_a = Box::pin(notify.notified());
  let mut fut_b = pin!(notify.notified());
  assert!(poll_once(fut_a.as_mut(), &waker_a).is_pending());
  assert!(poll_once(fut_b.as_mut(), &waker_b).is_pending());
  let result = catch_unwind(AssertUnwindSafe(|| notify.notify_one()));
  assert!(result.is_err(), "{}", EXPECT_PANIC_MSG);
  // The one-shot baton still belongs to `fut_a`, so cancelling it relays.
  drop(fut_a);
  assert_eq!(probe_b.wake_cnt.get(), 1);
  assert!(matches!(
    poll_once(fut_b.as_mut(), &waker_b),
    Poll::Ready(())
  ));
}

#[cfg(panic = "unwind")]
#[test]
fn notify_broadcast_panic() {
  let notify = Notify::new();
  let (waker_a, probe_a) = probe_waker();
  let (waker_b, probe_b) = probe_waker();
  probe_a.panic_on_wake.set(true);
  let mut fut_a = Box::pin(notify.notified());
  let mut fut_b = pin!(notify.notified());
  assert!(poll_once(fut_a.as_mut(), &waker_a).is_pending());
  assert!(poll_once(fut_b.as_mut(), &waker_b).is_pending());
  let result = catch_unwind(AssertUnwindSafe(|| notify.notify_waiter_li()));
  assert!(result.is_err(), "{}", EXPECT_PANIC_MSG);
  // The unwind must unlink the sentinel and clear the drain flag, so a later
  // one-shot still reaches the remaining waiter instead of being swallowed.
  notify.notify_one();
  assert_eq!(probe_b.wake_cnt.get(), 1);
  assert!(matches!(
    poll_once(fut_b.as_mut(), &waker_b),
    Poll::Ready(())
  ));
  drop(fut_a);
  let mut pending = pin!(notify.notified());
  assert!(poll_noop(pending.as_mut()).is_pending());
}

#[cfg(panic = "unwind")]
#[test]
fn notify_reenter_broadcast_panic() {
  let notify = Notify::new();
  let (waker_a, probe_a) = probe_waker();
  let (waker_b, probe_b) = probe_waker();
  let mut fut_a = pin!(notify.notified());
  let mut fut_b = pin!(notify.notified());
  assert!(poll_once(fut_a.as_mut(), &waker_a).is_pending());
  assert!(poll_once(fut_b.as_mut(), &waker_b).is_pending());
  // A re-enters the broadcast from its wake callback, which requests another
  // round, and B then panics on wake during that same drain.
  probe_a.wake_hook.set(Some(broadcast_once));
  probe_a.arg.set(ptr::from_ref(&notify).cast::<()>());
  probe_b.panic_on_wake.set(true);
  let result = catch_unwind(AssertUnwindSafe(|| notify.notify_waiter_li()));
  assert!(result.is_err(), "{}", EXPECT_PANIC_MSG);
  // The unwind must clear both flags, or the stale retry request would grant an
  // extra round to the next broadcast.
  assert_eq!(format!("{notify:?}"), IDLE_NOTIFY);
  // A later broadcast whose callback registers a fresh waiter D must not wake D
  // from an orphaned extra round left by the panic.
  let (waker_c, probe_c) = probe_waker();
  let mut fut_c = pin!(notify.notified());
  assert!(poll_once(fut_c.as_mut(), &waker_c).is_pending());
  let ctx = EnableCtx {
    notify: &notify,
    slot: Cell::new(None),
  };
  probe_c.wake_hook.set(Some(enable_register));
  probe_c.arg.set(ptr::from_ref(&ctx).cast::<()>());
  notify.notify_waiter_li();
  assert_eq!(probe_c.wake_cnt.get(), 1);
  let mut fresh = ctx.slot.take().expect(REGISTER_MSG);
  assert!(
    poll_noop(fresh.as_mut()).is_pending(),
    "a stale extra round must not drain a waiter registered behind the sentinel"
  );
  assert!(matches!(
    poll_once(fut_c.as_mut(), &waker_c),
    Poll::Ready(())
  ));
}

/// A permit stored during a drain must still be relayed when a later waker
/// panics, or the waiter queued behind the sentinel is stranded while the
/// notifier keeps a stale permit.
#[cfg(panic = "unwind")]
#[test]
fn notify_broadcast_panic_relays_stored_permit() {
  let notify = Notify::new();
  let (waker_a, probe_a) = probe_waker();
  let (waker_b, probe_b) = probe_waker();
  let (waker_c, probe_c) = probe_waker();
  let mut fut_a = pin!(notify.notified());
  let mut fut_b = pin!(notify.notified());
  let mut fut_c = pin!(notify.notified());
  assert!(poll_once(fut_a.as_mut(), &waker_a).is_pending());
  assert!(poll_once(fut_b.as_mut(), &waker_b).is_pending());
  assert!(poll_once(fut_c.as_mut(), &waker_c).is_pending());
  // A registers a waiter D behind the sentinel and stores a one-shot permit;
  // B then panics out of the drain before C is reached.
  let ctx = EnableCtx {
    notify: &notify,
    slot: Cell::new(None),
  };
  probe_a.wake_hook.set(Some(enable_then_notify_one));
  probe_a.arg.set(ptr::from_ref(&ctx).cast::<()>());
  probe_b.panic_on_wake.set(true);
  let result = catch_unwind(AssertUnwindSafe(|| notify.notify_waiter_li()));
  assert!(result.is_err(), "{}", EXPECT_PANIC_MSG);

  // The unwind cleared the drain, and the permit stored under it must relay to
  // the next queued waiter rather than stay stranded.
  assert_eq!(probe_c.wake_cnt.get(), 1, "the stored permit must wake C");
  assert!(matches!(
    poll_once(fut_c.as_mut(), &waker_c),
    Poll::Ready(())
  ));
  let mut fresh = ctx.slot.take().expect(REGISTER_MSG);
  assert!(
    poll_noop(fresh.as_mut()).is_pending(),
    "the relay must not also grant the waiter registered behind the sentinel"
  );
  assert_eq!(format!("{notify:?}"), IDLE_NOTIFY);
}

#[test]
fn sem_permit_debug() {
  let sem = Semaphore::new(1);
  let permit: SemaphorePermit<'_> = sem.try_acquire(1).expect(ONE_FREE_MSG);
  assert_eq!(format!("{permit:?}"), "SemaphorePermit { cnt: 1 }");
}
