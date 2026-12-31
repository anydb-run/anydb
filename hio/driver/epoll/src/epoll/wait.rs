//! Readiness wait and event dispatch of the epoll loop.

use hio_posix::err::{interrupted, last_os_err};

#[cfg(any(feature = "net", feature = "watch"))]
use super::defer::*;
use super::*;

/// Deletes one queued watch registration and hands back its parked waker.
#[cfg(feature = "watch")]
fn apply_watch_release(
  inner: &mut DriverInner,
  token: u64,
  fd: Rc<OwnedFd>,
  released_waker_li: &mut Vec<Waker>,
) {
  // The private duplicate kept its number taken; delete the interest and only
  // then let the descriptor close.
  inner.unregister_fd(fd.as_raw_fd());
  drop(fd);
  if let Some(slot) = inner.watch.remove(token) {
    released_waker_li.extend(slot.waker);
  }
}

impl EpollDriver {
  /// Deletes every watch registration this loop queued while it was borrowed.
  ///
  /// A wait that reuses the same owned descriptor before the next turn must
  /// drain the queued release first, or `EPOLL_CTL_ADD` collides with it. The
  /// single defer queue is drained whole; entries of other loops and of other
  /// kinds stay queued untouched.
  #[cfg(feature = "watch")]
  pub(crate) fn drain_defer_watch(&self) {
    let me = Rc::downgrade(&self.inner);
    let mut released_waker_li = Vec::new();
    let mut inner = self.inner.borrow_mut();
    DEFER.with(|queue| {
      queue.drain_owner_if(
        &me,
        |op| matches!(op, DeferOp::Watch { .. }),
        |op| {
          if let DeferOp::Watch { token, fd } = op {
            apply_watch_release(&mut inner, token, fd, &mut released_waker_li);
          }
        },
      );
    });
    drop(inner);
    drop(released_waker_li);
  }

  /// Waits for readiness and dispatches every event of the turn.
  pub(super) fn wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    // Deferred interest changes are applied under the borrow, then the hooks
    // are upgraded and run after it ended: a hook may drain a pool whose
    // payload destructors enter this driver again.
    // Wakers of released mount slots leave the loop borrow here, before their
    // destructors can re-enter the driver.
    #[cfg(feature = "watch")]
    let mut released_waker_li = Vec::new();
    // Wakers released by a rejected deferred interest change; they run after
    // the loop borrow so a woken task may enter the driver again.
    #[cfg(feature = "net")]
    let mut deferred_waker_li = Vec::new();
    // Deferred work is thread-local, so every entry names the loop that owns
    // it: another loop of this thread must never drain or remove its slots.
    // A clean turn owns no entry, so it pays one TLS lookup and one empty-flag
    // read and skips the weak downgrade entirely.
    #[cfg(any(feature = "net", feature = "watch"))]
    let defer_pending = DEFER.with(|queue| !queue.is_empty());
    #[cfg(any(feature = "net", feature = "watch"))]
    let me = defer_pending.then(|| Rc::downgrade(&self.inner));
    let mut live_li = {
      let mut inner = self.inner.borrow_mut();
      #[cfg(any(feature = "net", feature = "watch"))]
      if let Some(me) = &me {
        DEFER.with(|queue| {
          queue.drain_owner(me, |op| {
            match op {
              #[cfg(feature = "net")]
              DeferOp::Interest(entry) => {
                // The descriptor comes from the live slot, so a change queued
                // for a socket that was released or parked before this turn is
                // dropped instead of touching a stale descriptor number.
                let Some(ready) = inner.reactor.ready.lookup(entry.key) else {
                  return;
                };
                if !ready.registered() {
                  return;
                }
                let fd = ready.raw_fd();
                if fd < 0 {
                  return;
                }
                match inner.set_write_interest(entry.key, fd) {
                  Ok(()) => ready.mark_write_armed(),
                  Err(err) => {
                    ready.mark_write_disarmed();
                    ready.note_interest_error(
                      err.raw_os_error().unwrap_or(libc::EIO),
                      &mut deferred_waker_li,
                    );
                  }
                }
              }
              #[cfg(feature = "net")]
              DeferOp::Release(entry) => {
                // The kernel registration and the slot leave first, and only
                // then is the descriptor dropped: its number must stay taken
                // until no stale interest points at it anymore.
                inner.unregister_sock(entry.key, entry.fd.as_raw_fd());
                drop(entry.fd);
              }
              #[cfg(feature = "watch")]
              DeferOp::Mount { slot, fd } => {
                inner.unregister_fd(fd.as_raw_fd());
                inner.mount.remove(slot, &mut released_waker_li);
              }
              #[cfg(feature = "watch")]
              DeferOp::Watch { token, fd } => {
                apply_watch_release(&mut inner, token, fd, &mut released_waker_li);
              }
            }
          });
        });
      }
      inner.aux.take_live()
    };
    #[cfg(feature = "watch")]
    drop(released_waker_li);
    #[cfg(feature = "net")]
    wake_li(&mut deferred_waker_li);
    let aux_before: usize = live_li.iter().map(|hook| hook.drain()).sum();
    // Emptying outside the borrow drops the last hook before the cell is taken,
    // so a hook that owns a loop cannot re-enter it mid-`borrow_mut`.
    live_li.clear();
    self.inner.borrow_mut().aux.give_back(live_li);
    // A delivery latched before this turn must not be followed by a sleep that
    // would delay the task waiting for it, so the turn ends without a kernel
    // wait. The drain runs outside the loop borrow, and the wakers run after
    // the signal state borrow ended, so a woken task may enter the loop again.
    #[cfg(feature = "signal")]
    if self.signal_armed.get() {
      let hit = self.drain_signal_and_wake();
      if hit != 0 {
        // The turn ends here without ever marking the loop idle, so the awake
        // flag keeps whatever it held and costs no atomic step.
        return Ok(hit);
      }
    }
    // Only a turn that may sleep touches the awake flag: a polling turn leaves
    // it exactly as it was, so a remote wake during that window stays a
    // `NOTIFIED` bit on the sender's side and costs no system call. The idle
    // transition happens after the local drains above, so the window in which
    // a wake turns into a syscall is the kernel call itself.
    let may_block = aux_before == 0 && !timeout.is_some_and(|d| d.is_zero());
    // A notification that raced with the idle transition must not be slept
    // through, so that one turn degrades to a non-blocking harvest.
    let wait_timeout = if may_block {
      // A wake that raced the idle transition must not be slept through, so
      // that one turn degrades to a non-blocking harvest.
      if self.wake.reset_to_idle() {
        Some(Duration::ZERO)
      } else {
        timeout
      }
    } else {
      Some(Duration::ZERO)
    };
    // The wait needs only the descriptor and the event batch, so the loop is
    // released before the kernel parks this core instead of staying borrowed
    // for the whole sleep. The batch leaves the loop as well, so the bodies
    // that apply an event may borrow it mutably; it is put back once every
    // event of the turn has been dispatched.
    let (ep_fd, mut event_li) = {
      let mut inner = self.inner.borrow_mut();
      (inner.ep_fd.as_raw_fd(), take(&mut inner.event_li))
    };
    let cap = event_li.len();
    let n = match self.wait_once(ep_fd, &mut event_li, wait_timeout) {
      Ok(n) => n,
      // A signal interrupted the wait. Re-sleeping with the whole original
      // timeout would push every deadline back by the time already spent, so
      // the turn ends early and the executor recomputes the remaining time
      // from its clock, exactly like the `kqueue` backend.
      Err(err) if interrupted(&err) => {
        self.inner.borrow_mut().event_li = event_li;
        if may_block {
          self.wake.set_awake();
        }
        #[cfg(feature = "signal")]
        if self.signal_armed.get() {
          return Ok(self.drain_signal_and_wake());
        }
        return Ok(0);
      }
      Err(err) => {
        // The loop was marked idle before the call, so it must end the turn
        // running: an error must never leave the flag asleep outside the
        // `IDLE -> NOTIFIED -> AWAKE` cycle every sender relies on. The
        // event batch goes back too, so the next turn harvests into it.
        self.inner.borrow_mut().event_li = event_li;
        if may_block {
          self.wake.set_awake();
        }
        return Err(err);
      }
    };
    // One borrow dispatches the whole batch, restores the buffer and updates
    // the wake state, so the loop is never taken three times for one turn.
    let mut inner = self.inner.borrow_mut();
    let mut waker_li = take(&mut inner.waker_li);
    let mut wake_cnt = 0usize;
    for &ev in event_li.iter().take(n) {
      if ev.u64 == WAKE_UDATA {
        wake_cnt += 1;
        continue;
      }
      #[cfg(feature = "watch")]
      if ev.u64 == MOUNT_UDATA {
        inner.mount.on_event(&mut waker_li);
        continue;
      }
      #[cfg(feature = "watch")]
      if ev.u64 == INOTIFY_UDATA {
        // The shared descriptor interest is one-shot: the parked waiter
        // re-arms it after consuming this report, so an idle loop with no
        // directory waiter stops reporting an event nobody drains.
        inner.inotify_reported = true;
        if let Some(waker) = inner.inotify_waker.take() {
          waker_li.push(waker);
        }
        continue;
      }
      #[cfg(feature = "watch")]
      if (ev.u64 & WATCH_TAG_BIT) != 0 {
        inner.watch.on_event(ev.u64, ev.events, &mut waker_li);
        continue;
      }
      #[cfg(feature = "net")]
      if let Some(ready) = inner.reactor.ready.lookup(ReadyKey::decode(ev.u64)) {
        let report = ready_event(ev.events);
        ready.on_event(report, Self::WRITE_MASK, &mut waker_li);
        // The writable interest stays registered: the kernel reports the next
        // edge when a write hits `EAGAIN` again, so no interest change is owed
        // here and a steady writer never pays an `epoll_ctl` per park.
      }
    }
    // A saturated batch means the next turn needs every slot too, so grow the
    // buffer here, after the events were read; `reclaim_idle` shrinks it back
    // to `IDLE_EVENT_CAP` once the loop drains.
    if n == cap && cap < EVENT_BATCH_CAP {
      event_li.resize(EVENT_BATCH_CAP, epoll_event { events: 0, u64: 0 });
    }
    inner.event_li = event_li;
    // Consume the counter before re-arming. `set_awake` stores `AWAKE` and thus
    // clears a `NOTIFIED` bit set before that store, so it is only safe at this
    // point of the turn: the loop drains its source after this call, which picks
    // up any work published before the store, while a wake that sets the bit
    // after the store is seen by the next `reset_to_idle`, which then skips the
    // sleep. The wake descriptor is registered level-triggered (`EPOLLIN`
    // without `EPOLLET`), so a write racing this drain also leaves the counter
    // readable and the next wait returns immediately.
    if wake_cnt != 0 {
      self.wake.drain();
    }
    if may_block {
      self.wake.set_awake();
    }
    drop(inner);
    // A signal that interrupted the wait, or arrived beside the events this
    // turn harvested, is latched before the wakers run: a woken task may enter
    // the loop again as soon as the list drains, so the state borrow ends first.
    #[cfg(feature = "signal")]
    let sig_hit = if self.signal_armed.get() {
      self.drain_signal(&mut waker_li)
    } else {
      0
    };
    #[cfg(not(feature = "signal"))]
    let sig_hit = 0usize;
    wake_li(&mut waker_li);
    // The post-wake drain runs without the driver borrow for the same reason as
    // the pre-wait drain.
    let mut live_li = self.inner.borrow_mut().aux.take_live();
    let aux_cnt: usize = live_li.iter().map(|hook| hook.drain()).sum();
    // Clear before the cell is borrowed again so dropping the hooks cannot
    // re-enter the loop while `give_back` holds it.
    live_li.clear();
    self.inner.borrow_mut().aux.give_back(live_li);
    self.inner.borrow_mut().waker_li = waker_li;
    Ok(n + aux_cnt + sig_hit)
  }

  /// Runs one blocking wait with the widest timeout the kernel accepts.
  ///
  /// A kernel older than 5.11 answers the nanosecond syscall with `ENOSYS`;
  /// the answer is cached so only the first turn pays the probe and every
  /// later turn reaches `epoll_wait` directly.
  pub(super) fn wait_once(
    &self,
    ep_fd: RawFd,
    event_li: &mut [epoll_event],
    timeout: Option<Duration>,
  ) -> IoResult<usize> {
    let event_cap = event_li.len() as c_int;
    if self.pwait2.get() != PWAIT2_ABSENT {
      let timeout_ts = duration_to_timespec(timeout);
      let timeout_ptr = timeout_ts.as_ref().map_or(ptr::null(), ptr::from_ref);
      // SAFETY: `ep_fd` is a live epoll descriptor, `event_li` holds
      // `event_cap` writable slots, `timeout_ptr` is either null or names one
      // initialized `KernelTimespec`, and the null signal mask with a zero
      // size makes the kernel skip the set without reading either argument.
      let rc = unsafe {
        syscall(
          SYS_epoll_pwait2,
          ep_fd,
          event_li.as_mut_ptr(),
          event_cap,
          timeout_ptr,
          ptr::null::<c_void>(),
          0usize,
        )
      };
      if rc >= 0 {
        if self.pwait2.get() == PWAIT2_UNKNOWN {
          self.pwait2.set(PWAIT2_READY);
        }
        return Ok(rc as usize);
      }
      let err = last_os_err();
      if err.raw_os_error() != Some(ENOSYS) {
        // Any other answer proves the syscall exists, even when this call
        // failed; a later turn may still succeed with the same arguments.
        if self.pwait2.get() == PWAIT2_UNKNOWN {
          self.pwait2.set(PWAIT2_READY);
        }
        return Err(err);
      }
      // The kernel predates the nanosecond wait, so never probe it again.
      self.pwait2.set(PWAIT2_ABSENT);
    }
    let timeout_ms = duration_to_ms(timeout);
    // SAFETY: `ep_fd` is a live epoll descriptor and `event_li` holds
    // `event_cap` writable slots for the whole call.
    let rc = unsafe { epoll_wait(ep_fd, event_li.as_mut_ptr(), event_cap, timeout_ms) };
    if rc >= 0 {
      Ok(rc as usize)
    } else {
      Err(last_os_err())
    }
  }
}
