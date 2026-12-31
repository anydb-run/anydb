//! Owned semaphore acquisition tests for `Rc<Semaphore>` (`try_acquire_owned`, `acquire_owned`,
//! and `acquire_timeout_owned`).

#[cfg(feature = "hio_exec")]
use core::time::Duration;
use core::{
  cell::Cell,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use hio_exec::{CoreContext, JoinHandle, spawn_local};
#[cfg(feature = "hio_exec")]
use hio_sync::AcquireTimeoutError;
use hio_sync::{
  ClosedError, MAX_PERMIT, OwnedSemaphorePermit, Semaphore, TryAcquireError, acquire_pair,
  try_acquire_pair,
};

mod support;

use support::{poll_once, probe_waker};

type TestResult = Result<(), String>;

fn take_joined<T: 'static>(join: JoinHandle<T>) -> Result<T, String> {
  let mut join = pin!(join);
  let mut cx = Context::from_waker(Waker::noop());
  match join.as_mut().poll(&mut cx) {
    Poll::Ready(Ok(val)) => Ok(val),
    Poll::Ready(Err(err)) => Err(format!("task failed to join: {err:?}")),
    Poll::Pending => Err(String::from("expected joined task to be ready")),
  }
}

#[test]
fn try_acquire_owned_keeps_semaphore_alive_and_refunds_on_drop() -> TestResult {
  let sem = Rc::new(Semaphore::new(3));
  let weak = Rc::downgrade(&sem);
  let permit = sem
    .try_acquire_owned(2)
    .map_err(|err| format!("free permits should succeed: {err:?}"))?;
  assert_eq!(permit.cnt(), 2);
  assert_eq!(sem.available_permit(), 1);
  assert_eq!(
    sem.try_acquire_owned(2).err(),
    Some(TryAcquireError::NoPermit)
  );

  // Drop the caller handle; the owned permit keeps the semaphore alive and releases on drop.
  drop(sem);
  let strong = weak
    .upgrade()
    .ok_or_else(|| String::from("owned permit must keep semaphore alive"))?;
  assert_eq!(strong.available_permit(), 1);
  drop(permit);
  assert_eq!(strong.available_permit(), 3);

  strong.close();
  assert_eq!(
    strong.try_acquire_owned(1).err(),
    Some(TryAcquireError::Closed)
  );
  Ok(())
}

#[test]
fn acquire_owned_waits_fifo_and_handles_close() -> TestResult {
  let ctx = CoreContext::with_now_ns(0);
  let _enter = ctx.enter();

  let sem = Rc::new(Semaphore::new(2));
  let held = sem
    .try_acquire_owned(2)
    .map_err(|err| format!("initial try_acquire_owned failed: {err:?}"))?;

  let granted: Rc<Cell<Option<OwnedSemaphorePermit>>> = Rc::new(Cell::new(None));
  let task = spawn_local({
    let sem = Rc::clone(&sem);
    let granted = Rc::clone(&granted);
    async move { sem.acquire_owned(2).await.map(|p| granted.set(Some(p))) }
  });

  ctx.drive_until_idle();
  assert!(granted.take().is_none());

  drop(held);
  ctx.drive_until_idle();
  let res = take_joined(task)?;
  res.map_err(|err| format!("acquire_owned failed after release: {err:?}"))?;
  let permit = granted
    .take()
    .ok_or_else(|| String::from("missing granted owned permit"))?;
  assert_eq!(permit.cnt(), 2);
  assert_eq!(sem.available_permit(), 0);
  drop(permit);
  assert_eq!(sem.available_permit(), 2);

  // Contended waiter receives `ClosedError` once the semaphore closes.
  let hold_one = sem
    .try_acquire_owned(1)
    .map_err(|err| format!("hold_one failed: {err:?}"))?;
  let wait_closed = spawn_local({
    let sem = Rc::clone(&sem);
    async move { sem.acquire_owned(2).await }
  });
  ctx.drive_until_idle();
  sem.close();
  ctx.drive_until_idle();
  let closed_res = take_joined(wait_closed)?;
  assert!(matches!(closed_res, Err(ClosedError)));
  drop(hold_one);
  Ok(())
}

#[cfg(feature = "hio_exec")]
#[test]
fn acquire_timeout_owned_expires_and_succeeds_when_free() -> TestResult {
  let ctx = CoreContext::with_now_ns(0);
  let _enter = ctx.enter();

  let sem = Rc::new(Semaphore::new(1));
  let hold = sem
    .try_acquire_owned(1)
    .map_err(|err| format!("initial hold failed: {err:?}"))?;

  let timed_task = spawn_local({
    let sem = Rc::clone(&sem);
    async move { sem.acquire_timeout_owned(1, Duration::from_millis(2)).await }
  });
  ctx.drive_until_idle();
  ctx.advance_time(3_000_000);
  ctx.drive_until_idle();
  let timed_res = take_joined(timed_task)?;
  assert!(matches!(timed_res, Err(AcquireTimeoutError::TimedOut)));

  drop(hold);
  assert_eq!(sem.available_permit(), 1);
  let ok_task = spawn_local({
    let sem = Rc::clone(&sem);
    async move {
      let permit = sem
        .acquire_timeout_owned(1, Duration::from_millis(2))
        .await
        .map_err(|err| format!("free acquire_timeout_owned failed: {err:?}"))?;
      assert_eq!(permit.cnt(), 1);
      drop(permit);
      Ok::<(), String>(())
    }
  });
  ctx.drive_until_idle();
  take_joined(ok_task)??;
  assert_eq!(sem.available_permit(), 1);
  Ok(())
}

#[test]
fn acquire_pair_same_sem_over_max_permit_does_not_panic() -> TestResult {
  let ctx = CoreContext::with_now_ns(0);
  let _enter = ctx.enter();

  let sem = Rc::new(Semaphore::new(MAX_PERMIT));
  assert_eq!(
    try_acquire_pair(&sem, MAX_PERMIT, &sem, 1).err(),
    Some(TryAcquireError::NoPermit)
  );

  let task = spawn_local(Box::pin({
    let sem = Rc::clone(&sem);
    async move { acquire_pair(&sem, MAX_PERMIT, &sem, 1).await.map(|_| ()) }
  }));
  ctx.drive_until_idle();
  let res = take_joined(task)?;
  assert!(matches!(res, Err(ClosedError)));

  sem.close();
  assert_eq!(
    try_acquire_pair(&sem, MAX_PERMIT, &sem, 1).err(),
    Some(TryAcquireError::Closed)
  );
  Ok(())
}

#[test]
fn acquire_pair_over_max_permit_part_returns_error_without_panic() -> TestResult {
  let ctx = CoreContext::with_now_ns(0);
  let _enter = ctx.enter();

  let a = Rc::new(Semaphore::new(2));
  let b = Rc::new(Semaphore::new(2));
  assert_eq!(
    try_acquire_pair(&a, usize::MAX, &b, 1).err(),
    Some(TryAcquireError::NoPermit)
  );
  assert_eq!(
    try_acquire_pair(&a, 1, &b, usize::MAX).err(),
    Some(TryAcquireError::NoPermit)
  );
  assert_eq!(
    try_acquire_pair(&a, usize::MAX, &a, usize::MAX).err(),
    Some(TryAcquireError::NoPermit)
  );

  let task = spawn_local(Box::pin({
    let a = Rc::clone(&a);
    let b = Rc::clone(&b);
    async move { acquire_pair(&a, usize::MAX, &b, 1).await.map(|_| ()) }
  }));
  ctx.drive_until_idle();
  assert!(matches!(take_joined(task)?, Err(ClosedError)));

  // A rejected request leases nothing and leaves no waiter behind, so both
  // semaphores still hand out their full capacity.
  assert_eq!(a.available_permit(), 2);
  assert_eq!(b.available_permit(), 2);
  drop(
    a.try_acquire(2)
      .map_err(|err| format!("a must stay free: {err:?}"))?,
  );
  drop(
    b.try_acquire(2)
      .map_err(|err| format!("b must stay free: {err:?}"))?,
  );
  Ok(())
}

#[test]
fn acquire_pair_opposite_order_asymmetric_requests_complete() -> TestResult {
  let ctx = CoreContext::with_now_ns(0);
  let _enter = ctx.enter();

  let a = Rc::new(Semaphore::new(2));
  let b = Rc::new(Semaphore::new(2));
  // Holding one permit on `b` keeps the large-request side waiting while the
  // small-request side succeeds, so the retry loop runs before the release.
  let hold_b = b
    .try_acquire(1)
    .map_err(|err| format!("initial hold failed: {err:?}"))?;
  let completed = Rc::new(Cell::new(0_usize));
  let mut handle_li = Vec::with_capacity(4);

  for idx in 0..4_usize {
    let a = Rc::clone(&a);
    let b = Rc::clone(&b);
    let completed = Rc::clone(&completed);
    let task = spawn_local(Box::pin(async move {
      let (first, second) = if idx % 2 == 0 {
        acquire_pair(&a, 2, &b, 1).await
      } else {
        acquire_pair(&b, 2, &a, 1).await
      }
      .map_err(|err| format!("pair acquire failed: {err:?}"))?;
      assert_eq!((first.cnt(), second.cnt()), (2, 1));
      completed.set(completed.get() + 1);
      drop((first, second));
      Ok::<(), String>(())
    }));
    handle_li.push(task);
  }

  ctx.drive_until_idle();
  drop(hold_b);
  ctx.drive_until_idle();
  assert_eq!(completed.get(), 4, "every pair must finish after release");
  for handle in handle_li {
    take_joined(handle)??;
  }
  assert_eq!(a.available_permit(), 2);
  assert_eq!(b.available_permit(), 2);
  Ok(())
}

#[test]
fn acquire_pair_opposite_order_stress_completes_without_livelock() -> TestResult {
  let ctx = CoreContext::with_now_ns(0);
  let _enter = ctx.enter();

  let a = Rc::new(Semaphore::new(1));
  let b = Rc::new(Semaphore::new(1));
  let completed = Rc::new(Cell::new(0_usize));
  let mut handle_li = Vec::with_capacity(16);

  for idx in 0..16_usize {
    let a = Rc::clone(&a);
    let b = Rc::clone(&b);
    let completed = Rc::clone(&completed);
    let task = spawn_local(Box::pin(async move {
      let (p1, p2) = if idx % 2 == 0 {
        acquire_pair(&a, 1, &b, 1).await
      } else {
        acquire_pair(&b, 1, &a, 1).await
      }
      .map_err(|err| format!("pair acquire failed: {err:?}"))?;
      assert_eq!((p1.cnt(), p2.cnt()), (1, 1));
      completed.set(completed.get() + 1);
      drop((p1, p2));
      Ok::<(), String>(())
    }));
    handle_li.push(task);
  }

  ctx.drive_until_idle();
  assert_eq!(completed.get(), 16);
  for handle in handle_li {
    take_joined(handle)??;
  }
  assert_eq!(a.available_permit(), 1);
  assert_eq!(b.available_permit(), 1);
  Ok(())
}

#[test]
fn acquire_pair_owned_spare_global_not_ping_ponged_by_full_listener() {
  let global = Rc::new(Semaphore::new(2));
  let full = Rc::new(Semaphore::new(1));
  let spare = Rc::new(Semaphore::new(1));
  // One connection holds a global permit and the only permit of the full
  // listener, leaving one spare global permit for the other listener.
  let hold_global = global.try_acquire_owned(1).expect("global permit");
  let hold_full = full.try_acquire_owned(1).expect("listener permit");
  assert_eq!(global.available_permit(), 1);
  assert_eq!(full.available_permit(), 0);

  let (waker_full, probe_full) = probe_waker();
  let mut wait_full = pin!(global.acquire_pair_owned(&full, 1, 1));
  assert!(poll_once(wait_full.as_mut(), &waker_full).is_pending());
  assert_eq!(
    global.available_permit(),
    1,
    "a full listener must leave the spare global permit free"
  );
  assert_eq!(probe_full.wake_cnt.get(), 0);

  // The other listener takes the spare global permit and its own listener
  // permit without waking the full listener, so no ping-pong occurs.
  let (waker_spare, _probe_spare) = probe_waker();
  let mut take_spare = pin!(global.acquire_pair_owned(&spare, 1, 1));
  let ready_spare = poll_once(take_spare.as_mut(), &waker_spare);
  assert!(
    matches!(&ready_spare, Poll::Ready(Ok(_))),
    "the spare global permit must serve the other listener"
  );
  let Poll::Ready(Ok((pg, ps))) = ready_spare else {
    return;
  };
  assert_eq!((pg.cnt(), ps.cnt()), (1, 1));
  assert_eq!(global.available_permit(), 0);
  assert_eq!(spare.available_permit(), 0);
  assert_eq!(
    probe_full.wake_cnt.get(),
    0,
    "the full listener must not be woken by the other listener"
  );
  drop((pg, ps));
  assert_eq!(global.available_permit(), 1);
  assert_eq!(spare.available_permit(), 1);
  assert_eq!(probe_full.wake_cnt.get(), 0);

  // Releasing the full listener wakes its waiter once and completes the pair
  // on the spare global permit.
  drop(hold_full);
  assert_eq!(probe_full.wake_cnt.get(), 1);
  let ready_full = poll_once(wait_full.as_mut(), &waker_full);
  assert!(
    matches!(&ready_full, Poll::Ready(Ok(_))),
    "the released listener must complete its pair"
  );
  let Poll::Ready(Ok((pg, pf))) = ready_full else {
    return;
  };
  assert_eq!((pg.cnt(), pf.cnt()), (1, 1));
  assert_eq!(global.available_permit(), 0);
  assert_eq!(full.available_permit(), 0);
  drop((pg, pf));
  drop(hold_global);
  assert_eq!(global.available_permit(), 2);
  assert_eq!(full.available_permit(), 1);
}
