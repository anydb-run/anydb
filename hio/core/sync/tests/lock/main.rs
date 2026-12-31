//! Behavior of the single-core mutex and reader/writer lock.
//!
//! Every waker comes from the shared `support::probe_waker` fixture, so wake,
//! drop and re-entrant callback counts are exact and allocation only happens in
//! the test harness. The randomized cases use a deterministic xorshift stream
//! instead of an external crate, so a failure reproduces byte for byte.

pub(crate) use std::{
  cell::{Cell, RefCell},
  fmt::{Debug, Formatter, Result as FmtResult},
  future::Future,
  panic::{AssertUnwindSafe, catch_unwind},
  pin::{Pin, pin},
  ptr,
  rc::{Rc, Weak},
  task::{Context, Poll, Waker},
};

pub(crate) use hio_sync::{
  Mutex, MutexGuard, MutexLockFut, RwLock, RwLockReadFut, RwLockReadGuard, RwLockWriteFut,
  RwLockWriteGuard, TryLockError,
};

#[path = "../support/mod.rs"]
pub(crate) mod support;

pub(crate) use support::{poll_once, probe_waker};

/// Assertion message when a panic-enabled probe waker did not panic.
#[cfg(panic = "unwind")]
const EXPECT_PANIC_MSG: &str = "the probe waker was expected to panic";

/// Waiters queued by one randomized round.
#[cfg(miri)]
pub(crate) const WAITER_CNT: usize = 6;
/// Waiters queued by one randomized round.
#[cfg(not(miri))]
pub(crate) const WAITER_CNT: usize = 48;

/// Rounds of one randomized test.
#[cfg(miri)]
pub(crate) const ROUND_CNT: usize = 2;
/// Rounds of one randomized test.
#[cfg(not(miri))]
pub(crate) const ROUND_CNT: usize = 8;

/// Seed of the deterministic xorshift stream.
pub(crate) const SEED: u64 = 0x1234_5678_9abc_def1;

/// One queued mutex future together with the waker that drives it.
pub(crate) type MutexSlot<'a> = (Pin<Box<MutexLockFut<'a, u32>>>, Waker);

/// One queued read future together with the waker that drives it.
pub(crate) type ReadSlot<'a> = (Pin<Box<RwLockReadFut<'a, u64>>>, Waker);

/// One queued write future together with the waker that drives it.
pub(crate) type WriteSlot<'a> = (Pin<Box<RwLockWriteFut<'a, u64>>>, Waker);

/// Polls `fut` once with a no-op waker.
pub(crate) fn poll_noop<F: Future>(fut: Pin<&mut F>) -> Poll<F::Output> {
  fut.poll(&mut Context::from_waker(Waker::noop()))
}

/// Re-enters a mutex from inside a waker callback and queues one more waiter.
///
/// # Safety
///
/// `arg` must point to a live `Mutex<u32>` that outlives the probe waker.
pub(crate) unsafe fn reenter_lock(arg: *const ()) {
  // SAFETY: the caller guarantees `arg` points to a live mutex.
  let lock = unsafe { &*arg.cast::<Mutex<u32>>() };
  let mut fut = pin!(lock.lock());
  assert!(
    poll_noop(fut.as_mut()).is_pending(),
    "re-entrant lock poll acquired a held mutex"
  );
}

/// Re-enters a reader/writer lock from inside a waker callback and queues one
/// writer.
///
/// # Safety
///
/// `arg` must point to a live `RwLock<u64>` that outlives the probe waker.
pub(crate) unsafe fn reenter_rwlock(arg: *const ()) {
  // SAFETY: the caller guarantees `arg` points to a live reader/writer lock.
  let lock = unsafe { &*arg.cast::<RwLock<u64>>() };
  let mut fut = pin!(lock.write());
  assert!(
    poll_noop(fut.as_mut()).is_pending(),
    "re-entrant write poll acquired a held rwlock"
  );
}

/// Releases the mutex guard stored in a test slot.
///
/// # Safety
///
/// `arg` must point to a live `Cell<Option<MutexGuard<'_, u32>>>` that outlives
/// the probe waker, and the hook must run while no other borrow of that slot is
/// active. A repeated run no-ops because `take` leaves `None` behind.
pub(crate) unsafe fn release_mutex(arg: *const ()) {
  // SAFETY: the caller upholds the slot contract above; the hook runs from a
  // waker destructor, after every lock borrow has ended.
  let slot = unsafe { &*arg.cast::<Cell<Option<MutexGuard<'_, u32>>>>() };
  drop(slot.take());
}

/// Releases the write guard stored in a test slot.
///
/// # Safety
///
/// `arg` must point to a live `Cell<Option<RwLockWriteGuard<'_, u64>>>` that
/// outlives the probe waker, and the hook must run while no other borrow of that
/// slot is active. A repeated run no-ops because `take` leaves `None` behind.
pub(crate) unsafe fn release_rwlock_write(arg: *const ()) {
  // SAFETY: the caller upholds the slot contract above; the hook runs from a
  // waker destructor, after every lock borrow has ended.
  let slot = unsafe { &*arg.cast::<Cell<Option<RwLockWriteGuard<'_, u64>>>>() };
  drop(slot.take());
}

/// Releases the read guard stored in a test slot.
///
/// # Safety
///
/// `arg` must point to a live `Cell<Option<RwLockReadGuard<'_, u64>>>` that
/// outlives the probe waker, and the hook must run while no other borrow of that
/// slot is active. A repeated run no-ops because `take` leaves `None` behind.
pub(crate) unsafe fn release_rwlock_read(arg: *const ()) {
  // SAFETY: the caller upholds the slot contract above; the hook runs from a
  // waker destructor, after every lock borrow has ended.
  let slot = unsafe { &*arg.cast::<Cell<Option<RwLockReadGuard<'_, u64>>>>() };
  drop(slot.take());
}

/// Advances the deterministic xorshift stream.
pub(crate) fn rng_next(state: &mut u64) -> u64 {
  let mut next = *state;
  next ^= next << 13;
  next ^= next >> 7;
  next ^= next << 17;
  *state = next;
  next
}

/// Draws a value below `upper`.
pub(crate) fn rng_below(state: &mut u64, upper: usize) -> usize {
  debug_assert!(upper > 0);
  (rng_next(state) >> 33) as usize % upper
}

/// Drops one random slot, if any.
pub(crate) fn cancel_slot<T>(slot_li: &mut Vec<T>, state: &mut u64) {
  if slot_li.is_empty() {
    return;
  }
  let idx = rng_below(state, slot_li.len());
  drop(slot_li.swap_remove(idx));
}

// ---------------------------------------------------------------------------
// Re-entrant debug payloads
// ---------------------------------------------------------------------------

/// Payload that re-enters the mutex protecting it from `Debug::fmt`.
pub(crate) struct ReenterMutex {
  /// Weak handle to the mutex under test.
  lock: RefCell<Weak<Mutex<Self>>>,
}

impl Debug for ReenterMutex {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    let lock = self.lock.borrow().upgrade().expect("mutex is still alive");
    // The formatter must hold a real guard, so this attempt cannot acquire.
    assert_eq!(lock.try_lock().unwrap_err(), TryLockError::WouldBlock);
    f.write_str("reenter")
  }
}

/// Payload that re-enters the reader/writer lock from `Debug::fmt`.
pub(crate) struct ReenterRwLock {
  /// Weak handle to the lock under test.
  lock: RefCell<Weak<RwLock<Self>>>,
}

impl Debug for ReenterRwLock {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    let lock = self.lock.borrow().upgrade().expect("rwlock is still alive");
    // The formatter must hold a read guard, so this attempt cannot acquire.
    assert_eq!(lock.try_write().unwrap_err(), TryLockError::WouldBlock);
    f.write_str("reenter")
  }
}

// ---------------------------------------------------------------------------
// Mutex
// ---------------------------------------------------------------------------

#[test]
fn mutex_fast_path() {
  let lock = Mutex::from(7_u32);
  assert!(!lock.is_locked());
  let mut guard = lock.try_lock().expect("free mutex must lock");
  assert!(lock.is_locked());
  *guard += 1;
  assert_eq!(*guard, 8);
  assert_eq!(lock.try_lock().unwrap_err(), TryLockError::WouldBlock);
  assert_eq!(format!("{lock:?}"), "Mutex { locked: true }");
  drop(guard);
  assert!(!lock.is_locked());
  let guard = lock.try_lock().expect("released mutex must lock");
  assert_eq!(*guard, 8);
}

#[test]
fn mutex_value_access() {
  let mut lock = Mutex::new(1_u32);
  *lock.get_mut() = 2;
  assert_eq!(format!("{lock:?}"), "Mutex { locked: false, val: 2 }");
  assert_eq!(lock.into_inner(), 2);
  assert_eq!(Mutex::<u32>::default().into_inner(), 0);
}

#[test]
fn mutex_handoff() {
  let lock = Mutex::new(0_u32);
  let guard = lock.try_lock().expect("free mutex must lock");
  let (waker, probe) = probe_waker();
  let mut fut = Box::pin(lock.lock());
  assert!(poll_once(fut.as_mut(), &waker).is_pending());
  assert_eq!(probe.wake_cnt.get(), 0);
  drop(guard);
  assert_eq!(probe.wake_cnt.get(), 1);
  match poll_once(fut.as_mut(), &waker) {
    Poll::Ready(mut guard) => *guard = 1,
    Poll::Pending => panic!("granted mutex waiter stayed pending"),
  }
  drop(fut);
  assert!(!lock.is_locked());
}

#[test]
fn mutex_mutual_exclusion() {
  let lock = Mutex::new(0_u32);
  let guard = lock.try_lock().expect("free mutex must lock");
  let mut slot_li: Vec<MutexSlot<'_>> = Vec::new();
  for _ in 0..3 {
    let (waker, _probe) = probe_waker();
    let fut = Box::pin(lock.lock());
    slot_li.push((fut, waker));
  }
  for (fut, waker) in &mut slot_li {
    assert!(poll_once(fut.as_mut(), waker).is_pending());
  }
  drop(guard);
  let mut held = None;
  let mut pending_cnt = 0;
  for (fut, waker) in &mut slot_li {
    match poll_once(fut.as_mut(), waker) {
      Poll::Ready(guard) => {
        assert!(held.is_none(), "two mutex guards were live at once");
        held = Some(guard);
      }
      Poll::Pending => pending_cnt += 1,
    }
  }
  assert!(held.is_some(), "the front waiter was not granted");
  assert_eq!(pending_cnt, 2);
  drop(held);
  drop(slot_li);
  assert!(!lock.is_locked());
  assert!(lock.try_lock().is_ok());
}

#[test]
fn mutex_waker_replace() {
  let lock = Mutex::new(0_u32);
  let guard = lock.try_lock().expect("free mutex must lock");
  let (waker_a, probe_a) = probe_waker();
  let (waker_b, probe_b) = probe_waker();
  let mut fut = Box::pin(lock.lock());
  assert!(poll_once(fut.as_mut(), &waker_a).is_pending());
  assert!(poll_once(fut.as_mut(), &waker_b).is_pending());
  drop(guard);
  assert_eq!(
    probe_a.wake_cnt.get(),
    0,
    "the replaced waker must not wake"
  );
  assert_eq!(probe_b.wake_cnt.get(), 1, "the latest waker must wake");
  assert!(matches!(poll_once(fut.as_mut(), &waker_b), Poll::Ready(_)));
  drop(fut);
  assert!(!lock.is_locked());
}

#[test]
fn mutex_refresh_release() {
  let lock = Mutex::new(0_u32);
  let guard_slot = Cell::new(Some(lock.try_lock().expect("free mutex must lock")));
  let (waker_a, probe_a) = probe_waker();
  let (waker_b, _probe_b) = probe_waker();
  probe_a.drop_hook.set(Some(release_mutex));
  probe_a.arg.set(ptr::from_ref(&guard_slot).cast::<()>());
  let mut fut = Box::pin(lock.lock());
  assert!(poll_once(fut.as_mut(), &waker_a).is_pending());
  assert!(lock.is_locked());
  // Replacing the stored waker drops the old one, whose destructor releases the
  // mutex and hands the baton to this waiter. The re-poll must observe the
  // grant and return the guard instead of stranding the task.
  match poll_once(fut.as_mut(), &waker_b) {
    Poll::Ready(guard) => drop(guard),
    Poll::Pending => panic!("release during waker refresh stranded the mutex waiter"),
  }
  assert_eq!(
    probe_a.wake_cnt.get(),
    0,
    "the replaced waker must not wake"
  );
  drop(fut);
  assert!(!lock.is_locked());
  assert!(lock.try_lock().is_ok());
}

#[test]
fn mutex_cancel_queued() {
  let lock = Mutex::new(0_u32);
  let guard = lock.try_lock().expect("free mutex must lock");
  let (waker, _probe) = probe_waker();
  let mut fut = Box::pin(lock.lock());
  assert!(poll_once(fut.as_mut(), &waker).is_pending());
  drop(fut);
  drop(guard);
  assert!(!lock.is_locked());
  assert!(lock.try_lock().is_ok());
}

#[test]
fn mutex_cancel_granted() {
  let lock = Mutex::new(0_u32);
  let guard = lock.try_lock().expect("free mutex must lock");
  let (waker, probe) = probe_waker();
  let mut fut = Box::pin(lock.lock());
  assert!(poll_once(fut.as_mut(), &waker).is_pending());
  drop(guard);
  assert_eq!(probe.wake_cnt.get(), 1);
  // The future owns the baton, so cancelling it must hand the lock on.
  drop(fut);
  assert!(!lock.is_locked());
  assert!(lock.try_lock().is_ok());
}

#[test]
fn mutex_debug_reenter() {
  let lock = Rc::new_cyclic(|weak| {
    Mutex::new(ReenterMutex {
      lock: RefCell::new(weak.clone()),
    })
  });
  let guard = lock.try_lock().expect("free mutex must lock");
  assert_eq!(format!("{lock:?}"), "Mutex { locked: true }");
  drop(guard);
  // The free lock is formatted under a real guard, so the payload's own
  // `try_lock` hits `WouldBlock` instead of aliasing the guarded value.
  assert_eq!(format!("{lock:?}"), "Mutex { locked: false, val: reenter }");
}

#[test]
fn mutex_wake_reenter() {
  let lock = Mutex::new(0_u32);
  let guard = lock.try_lock().expect("free mutex must lock");
  let (waker, probe) = probe_waker();
  probe.wake_hook.set(Some(reenter_lock));
  probe.arg.set(ptr::from_ref(&lock).cast::<()>());
  let mut fut = pin!(lock.lock());
  assert!(poll_once(fut.as_mut(), &waker).is_pending());
  drop(guard);
  assert_eq!(probe.wake_cnt.get(), 1);
  match poll_once(fut.as_mut(), &waker) {
    Poll::Ready(guard) => drop(guard),
    Poll::Pending => panic!("granted mutex waiter stayed pending"),
  }
  assert!(!lock.is_locked());
}

#[test]
fn mutex_drop_reenter() {
  let lock = Mutex::new(0_u32);
  let guard = lock.try_lock().expect("free mutex must lock");
  let (waker, probe) = probe_waker();
  probe.drop_hook.set(Some(reenter_lock));
  probe.arg.set(ptr::from_ref(&lock).cast::<()>());
  // Leave the queued future's stored clone as the last strong reference, so
  // dropping the future runs the re-entrant destructor hook.
  drop(probe);
  let mut fut = Box::pin(lock.lock());
  assert!(poll_once(fut.as_mut(), &waker).is_pending());
  drop(waker);
  drop(fut);
  drop(guard);
  assert!(!lock.is_locked());
  assert!(lock.try_lock().is_ok());
}

#[cfg(panic = "unwind")]
#[test]
fn mutex_wake_panic() {
  let lock = Mutex::new(0_u32);
  let guard = lock.try_lock().expect("free mutex must lock");
  let (waker, probe) = probe_waker();
  probe.panic_on_wake.set(true);
  let mut fut = Box::pin(lock.lock());
  assert!(poll_once(fut.as_mut(), &waker).is_pending());
  let result = catch_unwind(AssertUnwindSafe(|| drop(guard)));
  assert!(result.is_err(), "{}", EXPECT_PANIC_MSG);
  // The baton still belongs to the granted waiter, so the lock stays taken.
  assert!(lock.try_lock().is_err());
  drop(fut);
  assert!(!lock.is_locked());
  assert!(lock.try_lock().is_ok());
}

#[test]
fn mutex_cancel_fuzz() {
  let mut state = SEED;
  for _ in 0..ROUND_CNT {
    let lock = Mutex::new(0_u32);
    let guard = lock.try_lock().expect("free mutex must lock");
    // Churn short-lived waiters to model repeated `select` timeouts.
    for _ in 0..4 {
      let (waker, _probe) = probe_waker();
      let mut fut = pin!(lock.lock());
      assert!(poll_once(fut.as_mut(), &waker).is_pending());
    }
    let mut slot_li: Vec<MutexSlot<'_>> = Vec::new();
    for _ in 0..WAITER_CNT {
      let (waker, _probe) = probe_waker();
      let mut fut = Box::pin(lock.lock());
      assert!(poll_once(fut.as_mut(), &waker).is_pending());
      slot_li.push((fut, waker));
    }
    while !slot_li.is_empty() && rng_below(&mut state, 3) == 0 {
      cancel_slot(&mut slot_li, &mut state);
    }
    drop(guard);
    // A slot dropped here may already own the baton, so its cancellation has
    // to pass the lock on instead of leaking it.
    cancel_slot(&mut slot_li, &mut state);
    while !slot_li.is_empty() {
      let mut progressed = false;
      let mut idx = 0;
      while idx < slot_li.len() {
        let slot = &mut slot_li[idx];
        let ready = match poll_once(slot.0.as_mut(), &slot.1) {
          Poll::Ready(guard) => Some(guard),
          Poll::Pending => None,
        };
        if let Some(guard) = ready {
          drop(guard);
          drop(slot_li.swap_remove(idx));
          progressed = true;
        } else {
          idx += 1;
        }
      }
      assert!(progressed, "mutex waiters made no progress");
    }
    assert!(!lock.is_locked());
    assert!(lock.try_lock().is_ok());
  }
}

// ---------------------------------------------------------------------------
// RwLock
// ---------------------------------------------------------------------------

#[test]
fn rwlock_fast_path() {
  let lock = RwLock::from(7_u32);
  let read_a = lock.try_read().expect("free rwlock must read");
  assert_eq!(*read_a, 7);
  let read_b = lock.try_read().expect("shared read must join");
  assert!(lock.try_write().is_err());
  drop(read_a);
  assert!(lock.try_write().is_err());
  drop(read_b);
  let mut write = lock.try_write().expect("last reader left");
  *write = 8;
  assert_eq!(format!("{lock:?}"), "RwLock { state: -1 }");
  drop(write);
  assert_eq!(*lock.try_read().expect("free rwlock must read"), 8);
}

#[test]
fn rwlock_value_access() {
  let mut lock = RwLock::new(3_u32);
  *lock.get_mut() = 4;
  assert_eq!(format!("{lock:?}"), "RwLock { state: 0, val: 4 }");
  assert_eq!(lock.into_inner(), 4);
  assert_eq!(RwLock::<u32>::default().into_inner(), 0);
}

#[test]
fn rwlock_read_fanout() {
  let lock = RwLock::new(5_u32);
  let write = lock.try_write().expect("free rwlock must write");
  let mut fut_a = pin!(lock.read());
  let mut fut_b = pin!(lock.read());
  assert!(poll_noop(fut_a.as_mut()).is_pending());
  assert!(poll_noop(fut_b.as_mut()).is_pending());
  assert!(lock.try_read().is_err());
  drop(write);
  let read_a = match poll_noop(fut_a.as_mut()) {
    Poll::Ready(guard) => guard,
    Poll::Pending => panic!("leading reader was not granted"),
  };
  let read_b = match poll_noop(fut_b.as_mut()) {
    Poll::Ready(guard) => guard,
    Poll::Pending => panic!("contiguous reader was not granted"),
  };
  assert_eq!(*read_a, 5);
  assert_eq!(*read_b, 5);
  assert!(lock.try_write().is_err());
  drop(read_a);
  drop(read_b);
  assert!(lock.try_write().is_ok());
}

mod part2;
