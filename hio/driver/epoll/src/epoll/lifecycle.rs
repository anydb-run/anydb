//! Platform wiring, driver contract and teardown of the epoll loop.

#[cfg(any(feature = "net", feature = "watch"))]
use super::defer::*;
use super::*;

impl Platform for EpollPlatform {
  type Topo = EpollTopo;
  type Wake = EpollWake;
  type Driver = EpollDriver;

  fn probe_topo() -> IoResult<EpollTopo> {
    EpollTopo::probe()
  }

  fn new_driver(cfg: &DriverCfg) -> IoResult<(Rc<EpollDriver>, EpollWake)> {
    EpollDriver::new(cfg)
  }
}

impl IoDriver for EpollDriver {
  type Wake = EpollWake;

  /// Readiness backend: every capability the compiled feature set promises.
  ///
  /// The readiness loop never registers fixed descriptor slots or fixed
  /// buffers and never sends zero-copy, so those flags stay at their disabled
  /// default. UDP segmentation and receive coalescing follow the `udp` feature,
  /// `send_file` uses `libc::sendfile`, which needs both the file and the
  /// stream layers, and kernel TLS follows the `ktls` feature of the stream
  /// layer.
  const CAP: Cap = Cap::new(ReactorKind::Epoll)
    .with_direct_io(cfg!(feature = "fs"))
    .with_send_file(cfg!(all(feature = "fs", feature = "tcp")))
    .with_ktls(cfg!(all(feature = "tcp", feature = "ktls")))
    .with_uds_pass(cfg!(feature = "uds"))
    .with_shm(cfg!(feature = "shm"))
    .with_watch(cfg!(feature = "watch"))
    .with_mount_watch(cfg!(feature = "watch"))
    .with_proc_spawn(cfg!(feature = "proc"))
    .with_tty(cfg!(feature = "tty"))
    .with_signal(CAP_SIGNAL);

  /// Readiness needs no submission: interests are registered at adoption.
  ///
  /// A latched signal delivery still counts as harvested work, so the caller
  /// does not treat the turn as idle and sleep through a ready task.
  #[inline]
  fn flush_submit(&self) -> IoResult<usize> {
    #[cfg(feature = "signal")]
    let hit = if self.signal_armed.get() {
      // The waker list of the loop is reused, so a latched delivery costs no
      // allocation on the submission path.
      self.drain_signal_and_wake()
    } else {
      0
    };
    #[cfg(not(feature = "signal"))]
    let hit = 0usize;
    Ok(hit)
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    self.wait(timeout)
  }

  fn reclaim_idle(&self) {
    #[cfg(any(feature = "net", feature = "fs"))]
    let now_ns = mono_now_ns();
    {
      let mut inner = self.inner.borrow_mut();
      #[cfg(feature = "net")]
      inner.reactor.ready.reclaim_idle();
      if inner.event_li.len() > IDLE_EVENT_CAP {
        inner.event_li.truncate(IDLE_EVENT_CAP);
        inner.event_li.shrink_to_fit();
      }
    }
    #[cfg(feature = "net")]
    {
      // Dead hooks are pruned while the cell is borrowed, but every callback
      // runs after the borrow ends so a hook may re-enter the driver.
      let hook_li = self.inner.borrow_mut().reactor.reclaim_live();
      for hook in hook_li {
        hook.on_reclaim(now_ns);
      }
    }
    #[cfg(feature = "fs")]
    if let Some(pool) = self.fs_pool.get() {
      pool.reclaim_idle(now_ns);
    }
  }

  #[inline]
  fn has_dirty_reclaim(&self) -> bool {
    let inner = self.inner.borrow();
    // Registered hooks and an oversized event list both need an idle pass even
    // when the readiness table has nothing to give back.
    #[cfg(not(feature = "net"))]
    let dirty = inner.event_li.len() > IDLE_EVENT_CAP;
    #[cfg(feature = "net")]
    let dirty = inner.event_li.len() > IDLE_EVENT_CAP
      || inner.reactor.has_reclaim()
      || inner.reactor.ready.has_idle_seg();
    drop(inner);
    #[cfg(feature = "fs")]
    if self
      .fs_pool
      .get()
      .is_some_and(|pool| pool.has_dirty_reclaim())
    {
      return true;
    }
    dirty
  }

  #[inline]
  fn raw_poll_handle(&self) -> Option<usize> {
    Some(self.inner.borrow().ep_fd.as_raw_fd() as usize)
  }

  fn local_wake(&self) -> EpollWake {
    self.wake.clone()
  }
}

impl Drop for EpollDriver {
  fn drop(&mut self) {
    // A socket handle may outlive this loop. Nothing can arm or deliver kernel
    // readiness once the registration is gone, so every remaining handle is
    // marked closed and its parked waiters are released with `EBADF` instead of
    // waiting forever on a dead owner.
    #[cfg(feature = "net")]
    {
      let mut waker_li = Vec::new();
      self
        .inner
        .borrow_mut()
        .reactor
        .ready
        .close_all(&mut waker_li);
      // The borrow is gone before any task runs, so a waker that re-enters the
      // driver finds the cell free. Each parked task is woken instead of merely
      // dropped: a dropped waker leaves the task parked forever, while a wake
      // makes its next poll observe the closed handle and return `EBADF`.
      for waker in waker_li {
        waker.wake();
      }
    }
    // The handler must stop touching this loop's event descriptor before the
    // loop goes away, so every watch is released while the descriptor is still
    // open. The wakers leave the borrow behind, then wake their tasks: a
    // dropped waker would leave a signal waiter parked forever, while a wake
    // makes its next poll observe the released watch.
    #[cfg(feature = "signal")]
    {
      let mut waker_li = Vec::new();
      let mut state = self.signal.borrow_mut();
      state.shutdown(&mut waker_li);
      drop(state);
      self.signal_armed.set(false);
      for waker in waker_li {
        waker.wake();
      }
    }
    // A release queued by a handle of this loop can no longer reach a turn, and
    // its descriptor would otherwise stay open past the loop that registered
    // it; the close below removes the interests anyway. Entries of other loops
    // stay queued for their own turn.
    #[cfg(any(feature = "net", feature = "watch"))]
    {
      let me = Rc::downgrade(&self.inner);
      // Use try_with because thread-local teardown may have already dropped DEFER.
      let _ = DEFER.try_with(|queue| queue.retain_other(&me));
    }
    self.wake.close();
  }
}
