//! Cancel and deadline-removal queues drained before each wait turn.

use std::{hint::spin_loop, thread::yield_now};

use super::*;

/// Bounded spin iterations waiting for an `SQPOLL` thread to advance `sq_head`.
const SQPOLL_BACKOFF_SPIN_MAX: u32 = 64;
/// Bounded yield rounds waiting for an `SQPOLL` thread when spinning is not enough.
const SQPOLL_BACKOFF_YIELD_MAX: u32 = 8;

/// Submits queued entries and, on `SQPOLL` rings, backs off briefly when the
/// kernel poller has not yet freed a slot after returning `Ok(0)`.
pub(super) fn submit_drain_step(inner: &mut DriverInner) -> IoResult<usize> {
  let before_head = inner.ring.cached_sq_head();
  let pushed = inner.ring.submit_and_wait(0, Some(Duration::ZERO))?;
  if pushed > 0 || !inner.ring.is_sqpoll() || inner.ring.sq_free() > 0 {
    return Ok(pushed);
  }
  for step in 0..(SQPOLL_BACKOFF_SPIN_MAX + SQPOLL_BACKOFF_YIELD_MAX) {
    if step < SQPOLL_BACKOFF_SPIN_MAX {
      spin_loop();
    } else {
      yield_now();
    }
    if inner.ring.needs_sq_wakeup() {
      let progressed = inner.ring.wake_sqpoll_and_progress(before_head)?;
      if progressed > 0 || inner.ring.sq_free_live() > 0 {
        return Ok(progressed.max(usize::from(inner.ring.sq_free() > 0)));
      }
    } else if inner.ring.sq_free_live() > 0 {
      let after_head = inner.ring.cached_sq_head();
      return Ok(after_head.wrapping_sub(before_head).max(1) as usize);
    }
  }
  Ok(0)
}

/// Moves queued cancellation identifiers into the submission ring.
pub(crate) fn queue_cancel_li(inner: &mut DriverInner) {
  // Cancellations have no ordering dependency, so the queue is consumed from
  // the back in place; the vector keeps its capacity for the next burst.
  while inner.ring.sq_free() > 0 {
    let Some(udata) = inner.cancel_li.pop() else {
      break;
    };
    let sqe = Sqe::prep_cancel_user_data(udata, UDATA_CANCEL, inner.ring.cqe_skip());
    inner.ring.push_sqe_known(sqe);
  }
}

/// Moves queued standalone-deadline removals into the submission ring.
///
/// Mirrors [`queue_cancel_li`]: every removal names the armed entry by its
/// `user_data`, and an entry that does not fit stays queued for the next flush
/// instead of being dropped.
pub(crate) fn queue_timeout_remove_li(inner: &mut DriverInner) {
  // Removals are independent too, so the queue is drained in place from the
  // back and keeps its allocation between bursts.
  while inner.ring.sq_free() > 0 {
    let Some(tag) = inner.timeout_remove_li.pop() else {
      break;
    };
    let sqe = Sqe::prep_timeout_remove(tag, UDATA_CANCEL);
    inner.ring.push_sqe_known(sqe);
  }
}

/// Pushes the cancel backlog and submits until the queue drains.
///
/// Returns how many entries the kernel accepted. A ring that stops accepting
/// entries keeps the remainder queued for the next turn instead of spinning.
pub(crate) fn flush_cancel_li(inner: &mut DriverInner) -> IoResult<usize> {
  let mut submitted = 0;
  loop {
    queue_cancel_li(inner);
    if inner.cancel_li.is_empty() {
      break;
    }
    let pushed = submit_drain_step(inner)?;
    if pushed == 0 && inner.ring.sq_free() == 0 {
      return Ok(submitted);
    }
    submitted += pushed;
  }
  // Entries that fit in the free slots are only staged above, so this final
  // submission is what puts every queued cancel and every staged user entry
  // into the kernel instead of leaving them in the userspace queue.
  submitted += inner.ring.submit_and_wait(0, Some(Duration::ZERO))?;
  inner.reclaim_msg_targets();
  Ok(submitted)
}

/// Submits a blanket cancel after making room for it.
///
/// Reports `Ok(true)` when the entry was queued and submitted, `Ok(false)` when
/// there is nothing to cancel or no free slot, and propagates any non-`EINTR`
/// submit failure so teardown can stop waiting on a broken ring.
pub(crate) fn push_cancel_any(inner: &mut DriverInner) -> IoResult<bool> {
  if (inner.slab.live_slot_cnt() == 0
    && !inner.has_armed_recv()
    && !inner.link_ts.has_live_kernel_slot())
    || inner.ring.sq_free() == 0
  {
    return Ok(false);
  }
  if inner
    .ring
    .push_sqe(Sqe::prep_cancel_any(UDATA_CANCEL))
    .is_err()
  {
    return Ok(false);
  }
  inner.ring.submit_zero_retry_eintr()?;
  Ok(true)
}
