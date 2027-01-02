//! The blocking wait turn: staging, one sleep and its single-shot fallback.

use hio_posix::err::interrupted;

use super::{queue::submit_drain_step, *};

/// Enters the ring to sleep for up to `timeout` after staging the wake poll.
///
/// A consumed wake entry stays armed in the kernel and an unconsumed one stays
/// staged for the next flush, so no enter error clears `wake_armed`: doing so
/// could stage a second poll on the same descriptor and deliver duplicate
/// wakes. An interrupted enter is the only error swallowed here.
#[inline]
fn block_once(inner: &mut DriverInner, timeout: Option<Duration>) -> IoResult<()> {
  let res = inner.ring.submit_and_wait(1, timeout);
  match res {
    Err(err) if !interrupted(&err) => Err(err),
    _ => Ok(()),
  }
}

/// Whether [`flush_staged`] must issue a non-blocking `submit_and_wait` enter.
#[inline]
const fn should_flush_staged(
  sq_unflushed: u32,
  sq_pending: u32,
  allow_iopoll: bool,
  is_iopoll: bool,
  live_slots: usize,
  needs_cq_flush: bool,
) -> bool {
  sq_unflushed > 0
    || sq_pending > 0
    || (allow_iopoll && is_iopoll && live_slots > 0)
    || needs_cq_flush
}

/// Enters the ring once to publish every staged entry and flush an overflowed
/// completion queue.
///
/// `allow_iopoll` lets a polled ring enter even when it stages nothing, because
/// its completions only appear when the device queue is polled; an idle polled
/// ring still pays no system call. Returns whether the kernel was entered, so
/// callers can skip a redundant tail `reap` when nothing could have appeared.
#[inline]
fn flush_staged(inner: &mut DriverInner, allow_iopoll: bool) -> IoResult<bool> {
  if should_flush_staged(
    inner.ring.sq_unflushed(),
    inner.ring.sq_pending(),
    allow_iopoll,
    inner.ring.is_iopoll(),
    inner.slab.live_slot_cnt(),
    inner.ring.needs_cq_flush(),
  ) {
    inner.ring.submit_and_wait(0, Some(Duration::ZERO))?;
    Ok(true)
  } else {
    Ok(false)
  }
}

/// Releases an oversized scratch buffer once idle reclamation runs.
pub(crate) fn shrink_scratch(inner: &mut DriverInner) {
  #[cfg(any(feature = "fs", feature = "tcp"))]
  inner.scratch.borrow_mut().trim();
  #[cfg(feature = "fs")]
  if inner.aux_live_li.is_empty() && inner.aux_live_li.capacity() > SCRATCH_KEEP {
    inner.aux_live_li = Vec::new();
  }
  // The deferral table grows to the highest slot index ever used; once no token
  // waits in it, the whole allocation can go.
  if inner.deferred_raw_li.capacity() > SCRATCH_KEEP && inner.deferred_live_cnt == 0 {
    inner.deferred_raw_li = Vec::new();
  }
  // The cancel and deadline-removal queues keep their capacity between bursts;
  // an idle turn hands an oversized allocation back while an active one keeps
  // the buffer it is about to refill.
  if inner.cancel_li.is_empty() && inner.cancel_li.capacity() > SCRATCH_KEEP {
    inner.cancel_li.shrink_to(SCRATCH_KEEP);
  }
  if inner.timeout_remove_li.is_empty() && inner.timeout_remove_li.capacity() > SCRATCH_KEEP {
    inner.timeout_remove_li.shrink_to(SCRATCH_KEEP);
  }
  if inner.pending_msg_target_li.is_empty() && inner.pending_msg_target_li.capacity() > SCRATCH_KEEP
  {
    inner.pending_msg_target_li.shrink_to(SCRATCH_KEEP);
  }
  #[cfg(any(feature = "net", feature = "fs"))]
  if inner.release_fd_li.is_empty() && inner.release_fd_li.capacity() > SCRATCH_KEEP {
    inner.release_fd_li.shrink_to(SCRATCH_KEEP);
  }
  #[cfg(feature = "net")]
  if inner.detach_wait_li.is_empty() && inner.detach_wait_li.capacity() > 0 {
    inner.detach_wait_li = Vec::new();
  }
}

/// Runs one submit-and-wait turn while the caller holds the cell borrow.
///
/// Splitting this out of [`IoDriver::submit_wait`] keeps every early error
/// inside the borrow, so the collected wakers and deferred tokens are still
/// released after the borrow ends.
pub(crate) fn submit_wait_inner(
  inner: &mut DriverInner,
  timeout: Option<Duration>,
  waker_li: &mut Vec<Waker>,
  release_raw_li: &mut Vec<Box<dyn Any>>,
) -> IoResult<usize> {
  let wake_before = inner.msg_wake_cnt + inner.event_wake_cnt;
  // Only enter when a cancel or a removal actually needs the kernel, so a wait
  // without pending work pays no extra submission.
  if !inner.cancel_li.is_empty() || !inner.timeout_remove_li.is_empty() {
    queue_cancel_li(inner);
    queue_timeout_remove_li(inner);
    while !inner.cancel_li.is_empty() || !inner.timeout_remove_li.is_empty() {
      let pushed = submit_drain_step(inner)?;
      if pushed == 0 && inner.ring.sq_free() == 0 {
        break;
      }
      queue_cancel_li(inner);
      queue_timeout_remove_li(inner);
    }
    inner.reclaim_msg_targets();
  }
  // A listener or managed pool may have parked on its multishot entry since
  // the last turn, so the entry is staged here and submitted by the same enter
  // that blocks.
  #[cfg(any(feature = "tcp", feature = "uds"))]
  inner.pump_multi_accept()?;
  #[cfg(feature = "tcp")]
  inner.pump_multi_recv()?;
  #[cfg(all(feature = "udp", feature = "tcp"))]
  inner.pump_multi_recvmsg(waker_li)?;
  let mut done = reap(inner, waker_li, release_raw_li);
  // A delivery already latched before this turn must not be followed by a
  // sleep that would delay the task waiting for it.
  #[cfg(feature = "signal")]
  let sig_hit_pre = drain_signal(inner, waker_li);
  #[cfg(not(feature = "signal"))]
  let sig_hit_pre = 0usize;
  let zero_timeout = timeout.is_some_and(|dur| dur.is_zero());
  // Stage the wake poll without its own enter: the blocking enter below
  // submits it together with every staged user entry in one syscall.
  if !zero_timeout && done == 0 && !inner.wake_armed {
    arm_wake_poll(inner)?;
  }
  // A wake that landed while reaping must turn the sleep into a non-blocking
  // turn, as must any already-published completion.
  let wake_fired = inner.msg_wake_cnt + inner.event_wake_cnt > wake_before;
  let can_block = done == 0
    && !wake_fired
    && !zero_timeout
    && inner.ring.cq_ready() == 0
    && inner.wake_armed
    && sig_hit_pre == 0;
  // A turn may publish new entries or sleep, so a final reap is only skipped
  // when the branch below proved that no completion can have appeared since
  // its own reap.
  let mut tail_reap = true;
  // A deferred fixed-slot release still holds the kernel file reference, so
  // staged entries must be published and the slot cleared before sleeping.
  #[cfg(any(feature = "net", feature = "fs"))]
  let can_block = if can_block && !inner.release_fd_li.is_empty() {
    let mut drain_ok = true;
    if inner.ring.sq_unflushed() > 0 || inner.ring.sq_pending_live() > 0 {
      match inner.ring.submit_and_wait(0, Some(Duration::ZERO)) {
        Ok(_) => {}
        Err(err) if interrupted(&err) => drain_ok = false,
        Err(err) => return Err(err),
      }
    }
    if drain_ok {
      inner.drain_release_fd_li();
      done += reap(inner, waker_li, release_raw_li);
      // The publish and reap above may have latched a wake, a completion or a
      // signal, so the blocking decision is taken again before sleeping.
      #[cfg(feature = "signal")]
      let sig_hit_drain = drain_signal(inner, waker_li);
      #[cfg(not(feature = "signal"))]
      let sig_hit_drain = 0usize;
      done += sig_hit_drain;
      let wake_fired_now = inner.msg_wake_cnt + inner.event_wake_cnt > wake_before;
      done == 0
        && !wake_fired_now
        && !zero_timeout
        && inner.ring.cq_ready() == 0
        && inner.wake_armed
        && sig_hit_drain == 0
    } else {
      false
    }
  } else {
    can_block
  };
  if can_block && done == 0 && inner.ring.cq_ready() == 0 {
    block_once(inner, timeout)?;
    done += reap(inner, waker_li, release_raw_li);
    // A kernel without multishot rejected the armed poll with `-EINVAL`
    // instead of blocking; the single-shot form is armed and blocked on so a
    // single blocking call still waits. A real wake is not a rejection, so a
    // poll that fired during the wait never seeds a duplicate.
    if done == 0
      && inner.msg_wake_cnt + inner.event_wake_cnt == wake_before
      && !inner.wake_armed
      && !inner.wake_poll_multi
    {
      arm_wake_poll(inner)?;
      // A delivery that landed during the fallback wait must not be followed
      // by a second sleep, so harvest it before deciding to block again.
      #[cfg(feature = "signal")]
      let sig_hit_fb = drain_signal(inner, waker_li);
      #[cfg(not(feature = "signal"))]
      let sig_hit_fb = 0usize;
      done += sig_hit_fb;
      let may_block = sig_hit_fb == 0 && inner.wake_armed;
      if may_block {
        block_once(inner, timeout)?;
      } else {
        // Flush the armed single-shot poll or staged entries without sleeping.
        tail_reap = flush_staged(inner, false)?;
      }
    } else {
      // The blocking enter and the reap above drained every completion, and
      // this branch submits nothing afterwards, so a second scan would only
      // walk an empty queue.
      tail_reap = false;
    }
  } else {
    // A non-blocking turn still publishes staged entries and flushes an
    // overflowed completion queue the kernel asked about. An active polled ring
    // also enters every turn, because its completions only appear when the
    // device queue is polled; an idle one pays no system call. When nothing
    // enters the kernel, the reap above already drained every completion.
    tail_reap = flush_staged(inner, true)? || inner.ring.cq_ready() > 0;
  }
  let reaped = if tail_reap {
    done + reap(inner, waker_li, release_raw_li)
  } else {
    done
  };
  inner.reclaim_msg_targets();
  // The blocking wait may have been interrupted by a signal, so latch it
  // before the wakers leave the cell borrow.
  #[cfg(feature = "signal")]
  let tail_hit = drain_signal(inner, waker_li);
  #[cfg(not(feature = "signal"))]
  let tail_hit = 0usize;
  // Every delivery this turn latched counts as harvested work, so a caller
  // waiting on signal alone does not treat the turn as idle.
  Ok(reaped + sig_hit_pre + tail_hit)
}

fn arm_wake_poll(inner: &mut DriverInner) -> IoResult<()> {
  if inner.wake_armed {
    return Ok(());
  }
  if inner.ring.sq_free() == 0 {
    loop {
      match submit_drain_step(inner) {
        Ok(_) => break,
        Err(err) if interrupted(&err) => continue,
        Err(err) => return Err(err),
      }
    }
  }
  if inner.ring.sq_free() == 0 {
    // Transient SQ backpressure (e.g. SQPOLL thread lagging `sq_head`): leave
    // `wake_armed = false` so `wait_inner` skips the blocking enter this turn
    // and harvests via `flush_staged` / `reap` instead of returning `WouldBlock`.
    return Ok(());
  }
  let fd = inner.wake.event_fd();
  let sqe = if inner.wake_poll_multi {
    Sqe::prep_poll_in_multi(fd, UDATA_WAKE_POLL)
  } else {
    Sqe::prep_poll_in(fd, UDATA_WAKE_POLL)
  };
  if inner.ring.push_sqe(sqe).is_err() {
    return Ok(());
  }
  inner.wake_armed = true;
  Ok(())
}
