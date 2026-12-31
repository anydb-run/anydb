//! Tests for `Gate`, `AbortSource`/`AbortToken`, and dynamic/paired `Semaphore`.
//!
//! Every wait node lives on a caller stack or in a caller box, so polling a
//! future by hand and dropping it proves that cancellation unlinks it and
//! refunds its permits. Probe wakers come from the shared `support::probe_waker`
//! fixture, whose optional hooks let the tests exercise re-entrant wake
//! callbacks and panicking wakers exactly.

#[cfg(feature = "hio_exec")]
use core::time::Duration;
use core::{
  cell::Cell,
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
#[cfg(panic = "unwind")]
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::rc::Rc;

use hio_exec::{CoreContext, JoinHandle, spawn_local};
use hio_sync::{
  AbortGuard, AbortSource, AbortedError, Gate, GateClosed, Semaphore, TryAcquireError,
  acquire_pair, try_acquire_pair,
};
#[cfg(feature = "hio_exec")]
use hio_sync::{AcquireTimeoutError, acquire_pair_timeout};

mod support;

use support::{poll_once, probe_waker};

/// Assertion message when a panic-enabled probe waker did not panic.
#[cfg(panic = "unwind")]
const EXPECT_PANIC_MSG: &str = "the probe waker was expected to panic";

/// Expectation message for entering an open gate.
const OPEN_GATE_MSG: &str = "enter an open gate";

/// Expectation message for a semaphore whose permits are all free.
const FREE_PERMIT_MSG: &str = "all permits are free";

/// Assertion message when a cancelled waiter left a stale queue entry.
const STALE_WAITER_MSG: &str = "a cancelled waiter stayed queued";

/// Deadline of a timed acquisition that must expire.
#[cfg(feature = "hio_exec")]
const TIMED_ACQUIRE: Duration = Duration::from_millis(2);

/// Deadline already satisfied by free permits.
#[cfg(feature = "hio_exec")]
const FREE_ACQUIRE: Duration = Duration::from_millis(1);

/// Clock advance that fires [`TIMED_ACQUIRE`] with a tick of slack.
#[cfg(feature = "hio_exec")]
const AFTER_TIMEOUT_NS: u64 = 3_000_000;

/// Polls a pinned future once with a no-op waker.
fn poll_noop<F: Future>(fut: Pin<&mut F>) -> Poll<F::Output> {
  fut.poll(&mut Context::from_waker(Waker::noop()))
}

/// Boxes a future that a test drops while a peer future stays queued.
///
/// A stack `pin!` lives until the end of its scope, so only a box can free the
/// pinned wait node in the middle of a test.
fn pin_box<F: Future>(fut: F) -> Pin<Box<F>> {
  Box::pin(fut)
}

/// Re-enters `abort` on the source behind `arg`, draining the next listener.
///
/// # Safety
///
/// `arg` must point to a live `AbortSource` that outlives the probe waker.
unsafe fn abort_twice(arg: *const ()) {
  // SAFETY: the caller guarantees `arg` points to a live abort source.
  let src = unsafe { &*arg.cast::<AbortSource>() };
  src.abort();
  src.abort();
}

#[track_caller]
fn assert_joined(join: JoinHandle<()>) {
  let mut join = pin!(join);
  let mut cx = Context::from_waker(Waker::noop());
  let poll = join.as_mut().poll(&mut cx);
  assert!(
    matches!(poll, Poll::Ready(Ok(()))),
    "expected joined task ok, got {poll:?}"
  );
}

#[test]
fn gate_close_drains_guard_and_rejects_late_enter() {
  let ctx = CoreContext::with_now_ns(0);
  let _enter = ctx.enter();

  let gate = Rc::new(Gate::new());
  let g1 = gate.enter().expect("open gate enter 1");
  let g2 = gate.enter().expect("open gate enter 2");
  assert_eq!(gate.active_cnt(), 2);

  let released = Rc::new(Cell::new(false));
  let closer = spawn_local({
    let gate = Rc::clone(&gate);
    let released = Rc::clone(&released);
    async move {
      gate.close().await;
      released.set(true);
    }
  });

  ctx.drive_until_idle();
  assert!(gate.is_closed());
  assert_eq!(
    gate.enter().expect_err("enter a closed gate must fail"),
    GateClosed
  );
  assert!(!released.get(), "close must wait until active guards drop");

  drop(g1);
  ctx.drive_until_idle();
  assert!(
    !released.get(),
    "close must still wait for second active guard"
  );

  drop(g2);
  ctx.drive_until_idle();
  assert!(released.get());
  assert_eq!(gate.active_cnt(), 0);
  assert_joined(closer);
}

#[test]
fn owned_gate_guard_and_pair_permits_release_on_drop() {
  let gate = Rc::new(Gate::new());
  let guard = gate.enter_owned().expect("open gate enter_owned");
  assert_eq!(gate.active_cnt(), 1);
  drop(guard);
  assert_eq!(gate.active_cnt(), 0);

  // `close` marks the gate closed synchronously, so a later owned entry fails.
  let closer = gate.close();
  assert!(gate.enter_owned().is_err());
  drop(closer);

  let a = Rc::new(Semaphore::new(2));
  let b = Rc::new(Semaphore::new(1));
  let (pa, pb) = a.try_acquire_pair_owned(&b, 2, 1).expect(FREE_PERMIT_MSG);
  assert_eq!((pa.cnt(), pb.cnt()), (2, 1));
  assert_eq!(a.available_permit(), 0);
  assert_eq!(b.available_permit(), 0);
  drop(pa);
  drop(pb);
  assert_eq!(a.available_permit(), 2);
  assert_eq!(b.available_permit(), 1);
}

#[cfg(feature = "hio_exec")]
#[test]
fn owned_pair_timeout_refunds_and_releases() {
  let ctx = CoreContext::with_now_ns(0);
  let _enter = ctx.enter();

  let a = Rc::new(Semaphore::new(2));
  let b = Rc::new(Semaphore::new(2));
  let hold_a = a.try_acquire(2).expect(FREE_PERMIT_MSG);
  let outcome: Rc<Cell<Option<AcquireTimeoutError>>> = Rc::new(Cell::new(None));
  let timed = spawn_local({
    let a = Rc::clone(&a);
    let b = Rc::clone(&b);
    let outcome = Rc::clone(&outcome);
    async move {
      let res = a.acquire_pair_timeout_owned(&b, 1, 1, TIMED_ACQUIRE).await;
      outcome.set(Some(res.expect_err("held permit must time out")));
    }
  });

  ctx.drive_until_idle();
  ctx.advance_time(AFTER_TIMEOUT_NS);
  ctx.drive_until_idle();
  assert_eq!(outcome.get(), Some(AcquireTimeoutError::TimedOut));
  assert_joined(timed);
  assert_eq!(b.available_permit(), 2);
  drop(hold_a);
  assert_eq!(a.available_permit(), 2);

  let (pa, pb) = a.try_acquire_pair_owned(&b, 1, 1).expect(FREE_PERMIT_MSG);
  assert_eq!((pa.cnt(), pb.cnt()), (1, 1));
  drop(pa);
  drop(pb);
  assert_eq!(a.available_permit(), 2);
  assert_eq!(b.available_permit(), 2);
}

#[test]
fn abort_source_broadcasts_and_allows_cancelled_waiter() {
  let ctx = CoreContext::with_now_ns(0);
  let _enter = ctx.enter();

  let src = AbortSource::new();
  assert!(!src.is_aborted());
  assert!(src.check().is_ok());

  let t1 = src.token();
  let t2 = src.token();
  let done1 = Rc::new(Cell::new(false));
  let done2 = Rc::new(Cell::new(false));

  let j1 = spawn_local({
    let done1 = Rc::clone(&done1);
    async move {
      t1.aborted().await;
      done1.set(true);
      assert_eq!(
        t1.check().expect_err("a cancelled token must report abort"),
        AbortedError
      );
    }
  });
  let j2 = spawn_local({
    let done2 = Rc::clone(&done2);
    async move {
      t2.aborted().await;
      done2.set(true);
      assert!(t2.is_aborted());
    }
  });

  ctx.drive_until_idle();
  assert!(!done1.get() && !done2.get());

  src.abort();
  src.abort();
  ctx.drive_until_idle();
  assert!(src.is_aborted());
  assert_eq!(
    src
      .check()
      .expect_err("an aborted source must report abort"),
    AbortedError
  );
  assert!(done1.get() && done2.get());
  assert_joined(j1);
  assert_joined(j2);

  // Already aborted source resolves immediately.
  let mut fut = pin!(src.aborted());
  let mut cx = Context::from_waker(Waker::noop());
  assert_eq!(fut.as_mut().poll(&mut cx), Poll::Ready(()));
}

#[test]
fn semaphore_update_limit_pair_and_timeout() {
  let ctx = CoreContext::with_now_ns(0);
  let _enter = ctx.enter();

  let count_sem = Rc::new(Semaphore::new(4));
  let mem_sem = Rc::new(Semaphore::new(100));

  // Shrink while leased: deficit absorbs returns without over-filling.
  let leased = count_sem.try_acquire(3).expect(FREE_PERMIT_MSG);
  count_sem.update_limit(2);
  assert_eq!(count_sem.limit(), 2);
  assert_eq!(count_sem.available_permit(), 0);
  drop(leased);
  assert_eq!(count_sem.available_permit(), 2);

  count_sem.update_limit(5);
  assert_eq!(count_sem.available_permit(), 5);

  // Pair try_acquire fails cleanly and refunds partial permit.
  assert_eq!(
    try_acquire_pair(&count_sem, 2, &mem_sem, 200)
      .expect_err("the pair must not fit both semaphores"),
    TryAcquireError::NoPermit
  );
  assert_eq!(count_sem.available_permit(), 5);

  // Same-semaphore pair checks combined capacity.
  let (p1, p2) = try_acquire_pair(&count_sem, 2, &count_sem, 3).expect(FREE_PERMIT_MSG);
  assert_eq!(count_sem.available_permit(), 0);
  drop((p1, p2));
  assert_eq!(count_sem.available_permit(), 5);

  // Deadlock-free asymmetric acquire_pair.
  let hold_mem = mem_sem.try_acquire(90).expect(FREE_PERMIT_MSG);
  let got_pair = Rc::new(Cell::new(false));
  let wait_pair = spawn_local({
    let count_sem = Rc::clone(&count_sem);
    let mem_sem = Rc::clone(&mem_sem);
    let got_pair = Rc::clone(&got_pair);
    async move {
      let (pa, pb) = acquire_pair(&count_sem, 3, &mem_sem, 50)
        .await
        .expect("the pair is open");
      assert_eq!(pa.cnt(), 3);
      assert_eq!(pb.cnt(), 50);
      got_pair.set(true);
    }
  });

  ctx.drive_until_idle();
  assert!(!got_pair.get());
  // Other task acquires from count_sem even while wait_pair wants both: wait_pair releases count_sem while waiting on mem_sem.
  let other_c = count_sem.try_acquire(5).expect(FREE_PERMIT_MSG);
  drop(hold_mem);
  drop(other_c);
  ctx.drive_until_idle();
  assert!(got_pair.get());
  assert_joined(wait_pair);

  // Timeout acquisition with deterministic wheel clock.
  #[cfg(feature = "hio_exec")]
  {
    let _busy = count_sem.try_acquire(5).expect(FREE_PERMIT_MSG);
    let timed_out = Rc::new(Cell::new(false));
    let t_job = spawn_local({
      let count_sem = Rc::clone(&count_sem);
      let timed_out = Rc::clone(&timed_out);
      async move {
        let res = count_sem.acquire_timeout(1, TIMED_ACQUIRE).await;
        assert_eq!(
          res.expect_err("the held leases must time the acquisition out"),
          AcquireTimeoutError::TimedOut
        );
        timed_out.set(true);
      }
    });
    ctx.drive_until_idle();
    assert!(!timed_out.get());
    ctx.advance_time(AFTER_TIMEOUT_NS);
    ctx.drive_until_idle();
    assert!(timed_out.get());
    assert_joined(t_job);
  }
}

#[test]
fn gate_multi_close_wakes_every_closer() {
  let ctx = CoreContext::with_now_ns(0);
  let _enter = ctx.enter();

  let gate = Rc::new(Gate::new());
  let g1 = gate.enter().expect(OPEN_GATE_MSG);
  let g2 = gate.enter().expect(OPEN_GATE_MSG);
  let closed_cnt = Rc::new(Cell::new(0_usize));
  let mut job_li = Vec::new();
  for _ in 0..3 {
    let gate = Rc::clone(&gate);
    let closed_cnt = Rc::clone(&closed_cnt);
    job_li.push(spawn_local(async move {
      gate.close().await;
      closed_cnt.set(closed_cnt.get() + 1);
    }));
  }

  ctx.drive_until_idle();
  assert!(gate.is_closed());
  assert_eq!(closed_cnt.get(), 0, "close must wait for active guards");

  drop(g1);
  ctx.drive_until_idle();
  assert_eq!(closed_cnt.get(), 0, "one active guard remains");

  drop(g2);
  ctx.drive_until_idle();
  assert_eq!(closed_cnt.get(), 3, "every concurrent closer must wake");
  assert_eq!(gate.active_cnt(), 0);
  assert_eq!(
    gate.enter().expect_err("enter a closed gate must fail"),
    GateClosed
  );
  for job in job_li {
    assert_joined(job);
  }
}

#[test]
fn gate_close_fut_cancel_unlinks_waiter() {
  let gate = Gate::new();
  let guard = gate.enter().expect(OPEN_GATE_MSG);
  let (waker, probe) = probe_waker();

  let mut cancelled = pin_box(gate.close());
  assert!(poll_once(cancelled.as_mut(), &waker).is_pending());
  let mut survivor = pin!(gate.close());
  assert!(poll_once(survivor.as_mut(), &waker).is_pending());

  // Dropping a queued closer must unlink its wait node, so the drain only
  // reaches the survivor and never touches freed memory.
  drop(cancelled);
  drop(guard);
  assert_eq!(probe.wake_cnt.get(), 1, "only the survivor wakes");
  assert!(matches!(
    poll_once(survivor.as_mut(), &waker),
    Poll::Ready(())
  ));
  assert!(gate.is_closed());
  assert_eq!(gate.active_cnt(), 0);
  assert_eq!(
    gate.enter().expect_err("enter a closed gate must fail"),
    GateClosed
  );
}

#[test]
fn abort_fut_cancel_unlinks_waiter() {
  let src = AbortSource::new();
  let (waker, probe) = probe_waker();

  let mut cancelled = pin_box(src.aborted());
  assert!(poll_once(cancelled.as_mut(), &waker).is_pending());
  let mut survivor = pin!(src.aborted());
  assert!(poll_once(survivor.as_mut(), &waker).is_pending());

  drop(cancelled);
  src.abort();
  assert_eq!(probe.wake_cnt.get(), 1, "only the survivor wakes");
  assert!(matches!(
    poll_once(survivor.as_mut(), &waker),
    Poll::Ready(())
  ));
  assert!(src.is_aborted());
  // A listener created after the abort resolves without registering.
  let mut late = pin!(src.aborted());
  assert_eq!(poll_noop(late.as_mut()), Poll::Ready(()));
}

#[test]
fn abort_reentrant_wake_drains_each_listener_once() {
  let src = AbortSource::new();
  let (w_reenter, reenter) = probe_waker();
  reenter.arg.set((&raw const src).cast::<()>());
  reenter.wake_hook.set(Some(abort_twice));
  let (w_plain, plain) = probe_waker();

  let mut first = pin!(src.aborted());
  let mut second = pin!(src.aborted());
  assert!(poll_once(first.as_mut(), &w_reenter).is_pending());
  assert!(poll_once(second.as_mut(), &w_plain).is_pending());

  // The first wake re-enters `abort`, which drains the second listener. The
  // outer drain must then stop instead of touching the already-popped node.
  src.abort();
  assert_eq!(reenter.wake_cnt.get(), 1);
  assert_eq!(plain.wake_cnt.get(), 1, "re-entrant drain woke the tail");
  assert!(matches!(
    poll_once(first.as_mut(), &w_reenter),
    Poll::Ready(())
  ));
  assert!(matches!(
    poll_once(second.as_mut(), &w_plain),
    Poll::Ready(())
  ));
}

#[cfg(panic = "unwind")]
#[test]
fn abort_drain_resumes_after_waker_panic() {
  let src = AbortSource::new();
  let (w_bad, bad) = probe_waker();
  bad.panic_on_wake.set(true);
  let (w_good, good) = probe_waker();

  let mut first = pin!(src.aborted());
  let mut second = pin!(src.aborted());
  assert!(poll_once(first.as_mut(), &w_bad).is_pending());
  assert!(poll_once(second.as_mut(), &w_good).is_pending());

  let panicked = catch_unwind(AssertUnwindSafe(|| src.abort()));
  assert!(panicked.is_err(), "{}", EXPECT_PANIC_MSG);
  // The panicking waker stranded the tail listener; a repeated abort resumes
  // the drain instead of returning early on the already-set flag.
  assert_eq!(good.wake_cnt.get(), 0);
  src.abort();
  assert_eq!(good.wake_cnt.get(), 1);
  assert!(matches!(poll_once(first.as_mut(), &w_bad), Poll::Ready(())));
  assert!(matches!(
    poll_once(second.as_mut(), &w_good),
    Poll::Ready(())
  ));
}

#[test]
fn sem_acquire_fut_cancel_unlinks_waiter() {
  let sem = Semaphore::new(1);
  let hold = sem.try_acquire(1).expect(FREE_PERMIT_MSG);
  let (waker, probe) = probe_waker();

  let mut fut = pin_box(sem.acquire(1));
  assert!(poll_once(fut.as_mut(), &waker).is_pending());
  drop(fut);
  drop(hold);

  assert_eq!(sem.available_permit(), 1);
  // `try_acquire` refuses while any waiter is queued, so success proves the
  // cancelled node left the chain.
  let permit = sem.try_acquire(1).expect(STALE_WAITER_MSG);
  assert_eq!(permit.cnt(), 1);
  assert_eq!(probe.wake_cnt.get(), 0);
}

#[test]
fn sem_cancel_hands_partial_grant_to_successor() {
  let sem = Semaphore::new(0);
  let mut first = pin_box(sem.acquire(4));
  assert!(poll_noop(first.as_mut()).is_pending());

  // Two permits only cover part of the front request, so the front waiter keeps
  // them assigned while staying queued.
  sem.add_permit(2);
  assert_eq!(sem.available_permit(), 0);
  let mut second = pin!(sem.acquire(2));
  assert!(poll_noop(second.as_mut()).is_pending());
  assert_eq!(sem.available_permit(), 0);

  // Cancelling the partially served front waiter must refund its grant to the
  // waiter behind it, not to the free pool.
  drop(first);
  match poll_noop(second.as_mut()) {
    Poll::Ready(Ok(permit)) => {
      assert_eq!(permit.cnt(), 2);
      assert_eq!(sem.available_permit(), 0, "the successor holds the grant");
    }
    other => panic!("the refunded grant must reach the successor: {other:?}"),
  }
  // The successor's lease returned both permits when the match ended, and no
  // stale waiter blocks the pool.
  assert_eq!(sem.available_permit(), 2);
  let permit = sem.try_acquire(2).expect(STALE_WAITER_MSG);
  drop(permit);
  assert_eq!(sem.available_permit(), 2);
}

#[test]
fn sem_update_limit_with_queued_waiter_and_deficit() {
  let sem = Semaphore::new(2);
  let leased = sem.try_acquire(2).expect(FREE_PERMIT_MSG);
  let mut fut = pin!(sem.acquire(3));
  assert!(poll_noop(fut.as_mut()).is_pending());

  // Raising the limit feeds the queued waiter instead of leaving it parked.
  sem.update_limit(5);
  assert_eq!(sem.limit(), 5);
  let grant = match poll_noop(fut.as_mut()) {
    Poll::Ready(Ok(permit)) => permit,
    other => panic!("the raised limit must satisfy the queued waiter: {other:?}"),
  };
  assert_eq!(grant.cnt(), 3);
  assert_eq!(sem.available_permit(), 0);

  // Shrinking below the outstanding leases becomes a deficit that returning
  // leases pay down before any permit is handed out again.
  sem.update_limit(3);
  assert_eq!(sem.limit(), 3);
  drop(leased);
  assert_eq!(sem.available_permit(), 0, "the deficit absorbed the return");
  drop(grant);
  assert_eq!(sem.available_permit(), 3);

  // A later shrink takes free permits directly.
  sem.update_limit(1);
  assert_eq!(sem.available_permit(), 1);
  assert_eq!(sem.limit(), 1);
}

#[test]
fn sem_add_permit_pays_down_the_shrink_deficit() {
  // Three leases leave one free permit before the shrink.
  let sem = Semaphore::new(4);
  let mut leased = sem.try_acquire(3).expect(FREE_PERMIT_MSG);
  // One of the three leases comes back through the explicit release below.
  leased
    .split(1)
    .expect("the lease holds one permit")
    .forget();
  // Shrinking to two takes the free permit and leaves one permit of the
  // outstanding leases as a deficit.
  sem.update_limit(2);
  assert_eq!(sem.available_permit(), 0);

  // A release is a return like any other, so it pays the deficit down first and
  // cannot raise the available count past the new capacity.
  sem.add_permit(1);
  assert_eq!(
    sem.available_permit(),
    0,
    "the deficit absorbed the release"
  );
  assert!(sem.available_permit() <= sem.limit());

  // The deficit is spent, so the remaining leases fill the limit exactly:
  // nothing was lost and nothing passed the new capacity.
  drop(leased);
  assert_eq!(sem.available_permit(), 2, "the returns stop at the limit");

  // A deficit larger than one release keeps the rest for the later returns.
  let sem = Semaphore::new(6);
  let mut leased = sem.try_acquire(6).expect(FREE_PERMIT_MSG);
  // Four of the six permits come back through the explicit releases below, so
  // their lease must not refund them a second time.
  leased
    .split(4)
    .expect("the lease holds four permits")
    .forget();
  sem.update_limit(2);
  assert_eq!(sem.available_permit(), 0);
  sem.add_permit(1);
  assert_eq!(
    sem.available_permit(),
    0,
    "a partial release leaves a deficit"
  );
  sem.add_permit(3);
  assert_eq!(
    sem.available_permit(),
    0,
    "the release exactly pays the deficit"
  );
  drop(leased);
  assert_eq!(
    sem.available_permit(),
    2,
    "the surplus returns are swallowed, so the count ends exactly at the limit"
  );
}

#[test]
fn sem_acquire_pair_opposite_order_make_progress() {
  let ctx = CoreContext::with_now_ns(0);
  let _enter = ctx.enter();

  let a = Rc::new(Semaphore::new(1));
  let b = Rc::new(Semaphore::new(1));
  // A third lease keeps `b` taken, so the first pair must give `a` back while
  // it waits and the swapped pair queues behind it instead of deadlocking.
  let hold_b = b.try_acquire(1).expect(FREE_PERMIT_MSG);
  let done_cnt = Rc::new(Cell::new(0_usize));

  let forward = spawn_local({
    let a = Rc::clone(&a);
    let b = Rc::clone(&b);
    let done_cnt = Rc::clone(&done_cnt);
    async move {
      let (pa, pb) = acquire_pair(&a, 1, &b, 1).await.expect("pair is open");
      assert_eq!((pa.cnt(), pb.cnt()), (1, 1));
      done_cnt.set(done_cnt.get() + 1);
      drop((pa, pb));
    }
  });
  let reverse = spawn_local({
    let a = Rc::clone(&a);
    let b = Rc::clone(&b);
    let done_cnt = Rc::clone(&done_cnt);
    async move {
      let (pb, pa) = acquire_pair(&b, 1, &a, 1).await.expect("pair is open");
      assert_eq!((pa.cnt(), pb.cnt()), (1, 1));
      done_cnt.set(done_cnt.get() + 1);
      drop((pa, pb));
    }
  });

  ctx.drive_until_idle();
  assert_eq!(done_cnt.get(), 0, "both pairs wait on the held permit");
  drop(hold_b);
  ctx.drive_until_idle();
  assert_eq!(done_cnt.get(), 2, "both pairs must finish");
  assert_eq!(a.available_permit(), 1);
  assert_eq!(b.available_permit(), 1);
  assert_joined(forward);
  assert_joined(reverse);
}

#[cfg(feature = "hio_exec")]
#[test]
fn sem_acquire_pair_timeout_refunds_without_waiter() {
  let ctx = CoreContext::with_now_ns(0);
  let _enter = ctx.enter();

  let a = Rc::new(Semaphore::new(3));
  let b = Rc::new(Semaphore::new(2));
  let hold_a = a.try_acquire(3).expect(FREE_PERMIT_MSG);
  let outcome: Rc<Cell<Option<AcquireTimeoutError>>> = Rc::new(Cell::new(None));

  let timed = spawn_local({
    let a = Rc::clone(&a);
    let b = Rc::clone(&b);
    let outcome = Rc::clone(&outcome);
    async move {
      let res = a.acquire_pair_timeout(&b, 2, 1, TIMED_ACQUIRE).await;
      outcome.set(Some(
        res.expect_err("the held lease must time the pair out"),
      ));
    }
  });

  ctx.drive_until_idle();
  assert_eq!(outcome.get(), None);
  ctx.advance_time(AFTER_TIMEOUT_NS);
  ctx.drive_until_idle();
  assert_eq!(outcome.get(), Some(AcquireTimeoutError::TimedOut));
  assert_joined(timed);

  // The timed-out pair never leased `b`, and dropping it removed the waiter
  // queued on `a`: `try_acquire` refuses while any waiter is queued.
  assert_eq!(b.available_permit(), 2);
  drop(hold_a);
  assert_eq!(a.available_permit(), 3);
  drop(a.try_acquire(3).expect(STALE_WAITER_MSG));
  drop(b.try_acquire(2).expect(STALE_WAITER_MSG));

  // The free-function form resolves immediately when both sides are free.
  let got_pair = Rc::new(Cell::new(false));
  let fast = spawn_local({
    let a = Rc::clone(&a);
    let b = Rc::clone(&b);
    let got_pair = Rc::clone(&got_pair);
    async move {
      let (pa, pb) = acquire_pair_timeout(&a, 2, &b, 1, FREE_ACQUIRE)
        .await
        .expect("both sides are free");
      assert_eq!((pa.cnt(), pb.cnt()), (2, 1));
      got_pair.set(true);
    }
  });
  ctx.drive_until_idle();
  assert!(got_pair.get());
  assert_joined(fast);
  assert_eq!(a.available_permit(), 3);
  assert_eq!(b.available_permit(), 2);
}

#[test]
fn abort_guard_aborts_on_drop_and_disarm_cancels_drop_abort() {
  let token = {
    let guard = AbortGuard::new();
    let tok = guard.token();
    assert!(!guard.is_aborted());
    assert!(!tok.is_aborted());
    assert!(!guard.source().is_aborted());
    tok
  };
  assert!(token.is_aborted());

  let disarmed = AbortGuard::new();
  let tok2 = disarmed.token();
  let src = disarmed.disarm();
  assert!(!tok2.is_aborted());
  assert!(!src.is_aborted());
  src.abort();
  assert!(tok2.is_aborted());
}

#[test]
fn abort_token_id_matches_source_and_clones_and_differs_across_sources() {
  let src_a = AbortSource::new();
  let src_b = AbortSource::new();
  let tok_a1 = src_a.token();
  let tok_a2 = tok_a1.clone();
  let tok_a3 = src_a.token();
  let tok_b = src_b.token();

  assert_eq!(tok_a1.id(), src_a.id());
  assert_eq!(tok_a1.id(), tok_a2.id());
  assert_eq!(tok_a1.id(), tok_a3.id());
  assert_ne!(tok_a1.id(), tok_b.id());
  assert_ne!(src_a.id(), src_b.id());
}
