use super::*;

#[test]
fn rwlock_write_preference() {
  let lock = RwLock::new(0_u32);
  let read_a = lock.try_read().expect("free rwlock must read");
  let (waker, probe) = probe_waker();
  let mut write_fut = pin!(lock.write());
  assert!(poll_once(write_fut.as_mut(), &waker).is_pending());
  assert!(
    lock.try_read().is_err(),
    "a queued writer must block new readers"
  );
  let mut read_fut = pin!(lock.read());
  assert!(poll_noop(read_fut.as_mut()).is_pending());
  for _ in 0..8 {
    assert!(
      lock.try_read().is_err(),
      "a stream of readers must not starve the queued writer"
    );
  }
  drop(read_a);
  assert_eq!(probe.wake_cnt.get(), 1, "the queued writer must wake");
  let mut write = match poll_once(write_fut.as_mut(), &waker) {
    Poll::Ready(guard) => guard,
    Poll::Pending => panic!("granted writer stayed pending"),
  };
  *write = 1;
  assert!(poll_noop(read_fut.as_mut()).is_pending());
  for _ in 0..8 {
    assert!(lock.try_read().is_err());
  }
  drop(write);
  let read_b = match poll_noop(read_fut.as_mut()) {
    Poll::Ready(guard) => guard,
    Poll::Pending => panic!("reader behind the writer was not granted"),
  };
  assert_eq!(*read_b, 1);
  drop(read_b);
  assert!(lock.try_write().is_ok());
}

#[test]
fn rwlock_write_cancel() {
  let lock = RwLock::new(0_u32);
  let read_a = lock.try_read().expect("free rwlock must read");
  let mut write_fut = Box::pin(lock.write());
  assert!(poll_noop(write_fut.as_mut()).is_pending());
  let mut read_fut = pin!(lock.read());
  assert!(poll_noop(read_fut.as_mut()).is_pending());
  assert!(lock.try_read().is_err());
  // Cancelling the queued writer must let the readers behind it proceed even
  // while an earlier reader still holds its lease.
  drop(write_fut);
  let read_b = match poll_noop(read_fut.as_mut()) {
    Poll::Ready(guard) => guard,
    Poll::Pending => panic!("reader stayed blocked by a cancelled writer"),
  };
  assert!(lock.try_write().is_err());
  drop(read_a);
  drop(read_b);
  assert!(lock.try_write().is_ok());
}

#[test]
fn rwlock_waker_replace() {
  let lock = RwLock::new(0_u64);
  let write = lock.try_write().expect("free rwlock must write");
  let (waker_a, probe_a) = probe_waker();
  let (waker_b, probe_b) = probe_waker();
  let mut fut = pin!(lock.write());
  assert!(poll_once(fut.as_mut(), &waker_a).is_pending());
  assert!(poll_once(fut.as_mut(), &waker_b).is_pending());
  drop(write);
  assert_eq!(
    probe_a.wake_cnt.get(),
    0,
    "the replaced waker must not wake"
  );
  assert_eq!(probe_b.wake_cnt.get(), 1, "the latest waker must wake");
  assert!(matches!(poll_once(fut.as_mut(), &waker_b), Poll::Ready(_)));
  assert!(lock.try_write().is_ok());
}

#[test]
fn rwlock_read_refresh_release() {
  let lock = RwLock::new(0_u64);
  let write_slot = Cell::new(Some(lock.try_write().expect("free rwlock must write")));
  let (waker_a, probe_a) = probe_waker();
  let (waker_b, _probe_b) = probe_waker();
  probe_a.drop_hook.set(Some(release_rwlock_write));
  probe_a.arg.set(ptr::from_ref(&write_slot).cast::<()>());
  let mut fut = pin!(lock.read());
  assert!(poll_once(fut.as_mut(), &waker_a).is_pending());
  assert!(lock.try_read().is_err());
  // Replacing the stored waker drops the old one, whose destructor releases the
  // writer lease and grants the queued reader. The re-poll must observe the
  // grant and return the read guard instead of stranding the task.
  match poll_once(fut.as_mut(), &waker_b) {
    Poll::Ready(guard) => drop(guard),
    Poll::Pending => panic!("release during waker refresh stranded the read waiter"),
  }
  assert!(lock.try_write().is_ok());
}

#[test]
fn rwlock_write_refresh_release() {
  let lock = RwLock::new(0_u64);
  let read_slot = Cell::new(Some(lock.try_read().expect("free rwlock must read")));
  let (waker_a, probe_a) = probe_waker();
  let (waker_b, _probe_b) = probe_waker();
  probe_a.drop_hook.set(Some(release_rwlock_read));
  probe_a.arg.set(ptr::from_ref(&read_slot).cast::<()>());
  let mut fut = pin!(lock.write());
  assert!(poll_once(fut.as_mut(), &waker_a).is_pending());
  assert!(lock.try_write().is_err());
  // Replacing the stored waker drops the old one, whose destructor releases the
  // last read lease and grants the queued writer. The re-poll must observe the
  // grant and return the write guard instead of stranding the task.
  match poll_once(fut.as_mut(), &waker_b) {
    Poll::Ready(guard) => drop(guard),
    Poll::Pending => panic!("release during waker refresh stranded the write waiter"),
  }
  assert!(lock.try_write().is_ok());
}

#[test]
fn rwlock_debug_reenter() {
  let lock = Rc::new_cyclic(|weak| {
    RwLock::new(ReenterRwLock {
      lock: RefCell::new(weak.clone()),
    })
  });
  // A free lock is formatted under a read guard, so the payload's own
  // `try_write` hits `WouldBlock` instead of aliasing the guarded value.
  assert_eq!(format!("{lock:?}"), "RwLock { state: 0, val: reenter }");

  // A queued writer blocks `try_read`, so the payload stays unformatted and no
  // reference to the value is ever formed.
  let read = lock.try_read().expect("free rwlock must read");
  let mut write_fut = Box::pin(lock.write());
  assert!(poll_noop(write_fut.as_mut()).is_pending());
  assert_eq!(format!("{lock:?}"), "RwLock { state: 1 }");
  drop(write_fut);
  drop(read);
  assert!(lock.try_write().is_ok());
}

#[test]
fn rwlock_wake_reenter() {
  let lock = RwLock::new(0_u64);
  let write = lock.try_write().expect("free rwlock must write");
  let (waker, probe) = probe_waker();
  probe.wake_hook.set(Some(reenter_rwlock));
  probe.arg.set(ptr::from_ref(&lock).cast::<()>());
  let mut read_fut = pin!(lock.read());
  assert!(poll_once(read_fut.as_mut(), &waker).is_pending());
  drop(write);
  assert_eq!(probe.wake_cnt.get(), 1);
  let read = match poll_once(read_fut.as_mut(), &waker) {
    Poll::Ready(guard) => guard,
    Poll::Pending => panic!("granted reader stayed pending"),
  };
  drop(read);
  assert!(lock.try_write().is_ok());
}

#[test]
fn rwlock_cancel_queued_write_behind_write() {
  let lock = RwLock::new(0_u64);
  let write = lock.try_write().expect("free rwlock must write");
  let mut write_fut = Box::pin(lock.write());
  assert!(poll_noop(write_fut.as_mut()).is_pending());
  let mut read_fut = pin!(lock.read());
  assert!(poll_noop(read_fut.as_mut()).is_pending());
  // The remaining writer still holds the lock, so this cancellation must not
  // grant the reader yet.
  drop(write_fut);
  assert!(poll_noop(read_fut.as_mut()).is_pending());
  assert!(lock.try_read().is_err());
  drop(write);
  let read = match poll_noop(read_fut.as_mut()) {
    Poll::Ready(guard) => guard,
    Poll::Pending => panic!("reader was not granted after the writer released"),
  };
  drop(read);
  assert!(lock.try_write().is_ok());
}

#[test]
fn rwlock_cancel_granted_write() {
  let lock = RwLock::new(0_u64);
  let read = lock.try_read().expect("free rwlock must read");
  let mut write_fut = Box::pin(lock.write());
  assert!(poll_noop(write_fut.as_mut()).is_pending());
  let mut read_fut = pin!(lock.read());
  assert!(poll_noop(read_fut.as_mut()).is_pending());
  // Releasing the reader grants the queued writer, which is then cancelled
  // before it polls; the reader behind it must take over.
  drop(read);
  drop(write_fut);
  let read_b = match poll_noop(read_fut.as_mut()) {
    Poll::Ready(guard) => guard,
    Poll::Pending => panic!("reader behind the cancelled writer was not granted"),
  };
  drop(read_b);
  assert!(lock.try_write().is_ok());
}

#[test]
fn rwlock_cancel_granted() {
  let lock = RwLock::new(0_u32);
  let read = lock.try_read().expect("free rwlock must read");
  let mut write_fut = Box::pin(lock.write());
  assert!(poll_noop(write_fut.as_mut()).is_pending());
  drop(read);
  // The writer baton arrived, so cancelling must release the write lease.
  drop(write_fut);
  assert!(lock.try_write().is_ok());

  let write = lock.try_write().expect("free rwlock must write");
  let mut read_a = Box::pin(lock.read());
  let mut read_b = Box::pin(lock.read());
  assert!(poll_noop(read_a.as_mut()).is_pending());
  assert!(poll_noop(read_b.as_mut()).is_pending());
  drop(write);
  // Both readers own a granted lease, so cancelling one leaves one count.
  drop(read_a);
  assert!(lock.try_write().is_err());
  drop(read_b);
  assert!(lock.try_write().is_ok());
}

#[test]
fn rwlock_cancel_fuzz() {
  let mut state = SEED;
  for _ in 0..ROUND_CNT {
    let lock = RwLock::new(0_u64);
    let write_guard = lock.try_write().expect("free rwlock must write");
    // Churn short-lived waiters to model repeated `select` timeouts.
    for idx in 0..4 {
      let (waker, _probe) = probe_waker();
      if idx % 2 == 0 {
        let mut fut = pin!(lock.read());
        assert!(poll_once(fut.as_mut(), &waker).is_pending());
      } else {
        let mut fut = pin!(lock.write());
        assert!(poll_once(fut.as_mut(), &waker).is_pending());
      }
    }
    let mut read_li: Vec<ReadSlot<'_>> = Vec::new();
    let mut write_li: Vec<WriteSlot<'_>> = Vec::new();
    for _ in 0..WAITER_CNT {
      let (waker, _probe) = probe_waker();
      if rng_below(&mut state, 2) == 0 {
        let mut fut = Box::pin(lock.read());
        assert!(poll_once(fut.as_mut(), &waker).is_pending());
        read_li.push((fut, waker));
      } else {
        let mut fut = Box::pin(lock.write());
        assert!(poll_once(fut.as_mut(), &waker).is_pending());
        write_li.push((fut, waker));
      }
    }
    // Cancel queued waiters before any baton can be handed out.
    for _ in 0..2 {
      if rng_below(&mut state, 2) == 0 {
        cancel_slot(&mut read_li, &mut state);
      } else {
        cancel_slot(&mut write_li, &mut state);
      }
    }
    drop(write_guard);
    // Cancelling now may release a lease that a baton already granted.
    cancel_slot(&mut read_li, &mut state);
    cancel_slot(&mut write_li, &mut state);
    while !read_li.is_empty() || !write_li.is_empty() {
      let mut progressed = false;
      let mut idx = 0;
      while idx < read_li.len() {
        let slot = &mut read_li[idx];
        let ready = match poll_once(slot.0.as_mut(), &slot.1) {
          Poll::Ready(guard) => Some(guard),
          Poll::Pending => None,
        };
        if let Some(guard) = ready {
          drop(guard);
          drop(read_li.swap_remove(idx));
          progressed = true;
        } else {
          idx += 1;
        }
      }
      let mut idx = 0;
      while idx < write_li.len() {
        let slot = &mut write_li[idx];
        let ready = match poll_once(slot.0.as_mut(), &slot.1) {
          Poll::Ready(guard) => Some(guard),
          Poll::Pending => None,
        };
        if let Some(guard) = ready {
          drop(guard);
          drop(write_li.swap_remove(idx));
          progressed = true;
        } else {
          idx += 1;
        }
      }
      assert!(progressed, "rwlock waiters made no progress");
    }
    assert!(lock.try_write().is_ok());
  }
}
