//! Submission publishing and kernel entry of the ring.

use hio_posix::{
  err::{interrupted, last_os_err},
  time::{MAX_KTIME_SEC, NS_PER_MS},
};

use super::*;

impl RawRing {
  /// Publishes every staged entry and reports how many were published.
  pub(crate) fn flush_sq(&mut self) -> u32 {
    let pending = self.sq_tail_raw.wrapping_sub(self.sq_published);
    if pending == 0 {
      return 0;
    }
    // SAFETY: `sq_tail` points at the shared tail word for the whole ring
    // lifetime; the Release store makes the entry writes above visible to the
    // kernel before the new tail.
    unsafe { &*self.sq_tail }.store(self.sq_tail_raw, Ordering::Release);
    self.sq_published = self.sq_tail_raw;
    self.sq_submitted.commit_from(&mut self.sq_staged);
    pending
  }

  /// Loads the shared submission head cursor.
  pub(super) fn sq_head_load(&self) -> u32 {
    // SAFETY: `sq_head` points at the shared head word for the whole ring
    // lifetime; the Acquire load observes the kernel's consumption updates.
    unsafe { &*self.sq_head }.load(Ordering::Acquire)
  }

  /// Reads the shared submission head and keeps it as the local cursor.
  #[inline]
  fn refresh_sq_head(&mut self) -> u32 {
    let head = self.sq_head_load();
    self.cached_sq_head = head;
    head
  }

  /// Number of published entries the kernel has not consumed yet.
  ///
  /// The cached head is never ahead of the kernel head, so the answer is a
  /// conservative upper bound and needs no per-call acquire load. A caller
  /// that submits again rechecks the live cursor before it publishes.
  #[inline]
  pub(crate) fn sq_pending(&self) -> u32 {
    #[cfg(debug_assertions)]
    self.debug_check_cached_head();
    self.sq_published.wrapping_sub(self.cached_sq_head)
  }

  /// Asserts that the cached head never passed the kernel head.
  ///
  /// Only a debug build pays the acquire load; it catches a wrapping comparison
  /// that would otherwise hand out a submission slot the kernel still owns.
  #[cfg(debug_assertions)]
  #[inline]
  fn debug_check_cached_head(&self) {
    let live = self.sq_head_load();
    debug_assert!(
      self.cached_sq_head.wrapping_sub(live) as i32 <= 0,
      "cached submission head passed the kernel head"
    );
  }

  /// Reports whether the kernel asked for an enter to flush task work or an
  /// overflowed completion queue.
  pub(crate) fn needs_cq_flush(&self) -> bool {
    Self::flag_needs_enter(self.sq_flag_load(Ordering::Acquire))
  }

  /// Loads the shared submission flags word with the given ordering.
  #[inline]
  fn sq_flag_load(&self, order: Ordering) -> u32 {
    // SAFETY: `sq_flag` points at the shared submission flags word for the
    // whole ring lifetime.
    unsafe { &*self.sq_flag }.load(order)
  }

  /// Reports whether a submission flags word asks the issuer to enter.
  #[inline]
  fn flag_needs_enter(flag: u32) -> bool {
    flag & (IORING_SQ_CQ_OVERFLOW | IORING_SQ_TASKRUN) != 0
  }

  /// Number of completions the kernel has published but not been consumed.
  pub(crate) fn cq_ready(&self) -> u32 {
    // SAFETY: `cq_tail` addresses the shared completion tail for the whole ring
    // lifetime, and the Acquire load observes the kernel's publication. The
    // local cursor is at most the head the kernel knows because this side is
    // the single consumer and publishes every advance.
    let tail = unsafe { &*self.cq_tail }.load(Ordering::Acquire);
    tail.wrapping_sub(self.cq_head_raw)
  }

  /// Submission entries the kernel has not taken yet.
  #[inline]
  pub(crate) fn sq_free(&self) -> u32 {
    #[cfg(debug_assertions)]
    self.debug_check_cached_head();
    // A cached head below the live one only makes this answer smaller, and the
    // caller still rechecks `push_sqe`, so no submission is ever lost.
    let head = if self.sq_tail_raw.wrapping_sub(self.cached_sq_head) >= self.sq_entry_cnt {
      self.sq_head_load()
    } else {
      self.cached_sq_head
    };
    self
      .sq_entry_cnt
      .wrapping_sub(self.sq_tail_raw.wrapping_sub(head))
  }

  /// Negotiated submission depth.
  #[inline]
  pub(crate) fn sq_cap(&self) -> u32 {
    self.sq_entry_cnt
  }

  /// Negotiated completion depth.
  #[inline]
  pub(crate) fn cq_cap(&self) -> u32 {
    self.cq_entry_cnt
  }

  /// Completion depth as a multiple of the submission depth.
  #[inline]
  pub(crate) fn cq_mult(&self) -> u32 {
    self.cq_cap().div_ceil(self.sq_entry_cnt)
  }

  /// Setup tier whose candidate the kernel accepted.
  #[inline]
  pub(crate) fn setup_tier(&self) -> SetupTier {
    self.setup_tier
  }

  /// Wait policy the accepted setup flags can honour.
  ///
  /// A rejected kernel poll mode reports `Interrupt`, while user-space busy
  /// polling survives because it only drains completions already in the ring.
  #[inline]
  pub(crate) fn effective_poll_mode(&self, requested: PollMode) -> PollMode {
    if self.setup_flag & IORING_SETUP_SQPOLL != 0 {
      return match requested {
        PollMode::SqPoll { .. } => requested,
        _ => PollMode::Interrupt,
      };
    }
    if self.setup_flag & IORING_SETUP_IOPOLL != 0 {
      return PollMode::IoPoll;
    }
    match requested {
      PollMode::BusyPoll { .. } => requested,
      _ => PollMode::Interrupt,
    }
  }

  /// Whether the kernel polls device completions instead of interrupting.
  ///
  /// An `IOPOLL` ring only writes a completion when an enter asks for events,
  /// so even a non-blocking turn must carry `IORING_ENTER_GETEVENTS`.
  #[inline]
  pub(crate) fn is_iopoll(&self) -> bool {
    self.setup_flag & IORING_SETUP_IOPOLL != 0
  }

  /// Entries staged in the ring but not published to the kernel.
  #[inline]
  pub(crate) fn sq_unflushed(&self) -> u32 {
    self.sq_tail_raw.wrapping_sub(self.sq_published)
  }

  /// Whether a successful entry can suppress its own completion.
  #[inline]
  pub(crate) fn cqe_skip(&self) -> bool {
    self.feat_flag & IORING_FEAT_CQE_SKIP != 0
  }

  /// Wake state this ring shares with every handle.
  #[inline]
  pub(crate) fn wake_inner(&self) -> &Arc<WakeInner> {
    &self.wake_inner
  }

  /// Real ring descriptor, even when `io_uring_enter` addresses an index.
  #[inline]
  pub(crate) fn ring_raw_fd(&self) -> RawFd {
    self.wake_inner.ring_fd.as_raw_fd()
  }

  /// Whether this ring runs a kernel `SQPOLL` thread.
  #[inline]
  pub(crate) fn is_sqpoll(&self) -> bool {
    self.setup_flag & IORING_SETUP_SQPOLL != 0
  }

  /// Cached submission head cursor.
  #[inline]
  pub(crate) fn cached_sq_head(&self) -> u32 {
    self.cached_sq_head
  }

  /// Refreshes the shared submission head and reports unconsumed published entries.
  #[inline]
  pub(crate) fn sq_pending_live(&mut self) -> u32 {
    let head = self.refresh_sq_head();
    self.sq_published.wrapping_sub(head)
  }

  /// Refreshes the shared submission head and reports free submission slots.
  #[inline]
  pub(crate) fn sq_free_live(&mut self) -> u32 {
    let head = self.refresh_sq_head();
    self
      .sq_entry_cnt
      .wrapping_sub(self.sq_tail_raw.wrapping_sub(head))
  }

  /// Checks whether the `SQPOLL` thread parked and requires an enter wakeup.
  #[inline]
  pub(crate) fn needs_sq_wakeup(&self) -> bool {
    fence(Ordering::SeqCst);
    self.sq_flag_load(Ordering::Relaxed) & IORING_SQ_NEED_WAKEUP != 0
  }

  /// Issues `IORING_ENTER_SQ_WAKEUP` for a parked `SQPOLL` thread (retrying
  /// `EINTR`) and reports how many entries `sq_head` advanced since `before_head`.
  pub(crate) fn wake_sqpoll_and_progress(&mut self, before_head: u32) -> IoResult<usize> {
    let mut flag = IORING_ENTER_SQ_WAKEUP;
    if self.ring_registered {
      flag |= IORING_ENTER_REGISTERED_RING;
    }
    loop {
      let to_submit = self.sq_published.wrapping_sub(self.refresh_sq_head());
      if to_submit == 0 {
        return Ok(self.cached_sq_head.wrapping_sub(before_head) as usize);
      }
      match sys_io_uring_enter(self.enter_fd, to_submit, 0, flag, null(), 0) {
        Ok(_) => {
          let after_head = self.refresh_sq_head();
          return Ok(after_head.wrapping_sub(before_head) as usize);
        }
        Err(err) if interrupted(&err) => continue,
        Err(err) => {
          self.refresh_sq_head();
          return Err(err);
        }
      }
    }
  }

  /// Publishes staged entries for an `SQPOLL` ring, entering only when
  /// `IORING_SQ_NEED_WAKEUP` is set.
  pub(crate) fn publish_sq_for_sqpoll(&mut self) -> IoResult<()> {
    let pending = self.flush_sq();
    let before_head = self.cached_sq_head;
    if (pending > 0 || self.sq_published != self.refresh_sq_head()) && self.needs_sq_wakeup() {
      self.wake_sqpoll_and_progress(before_head)?;
    }
    Ok(())
  }

  /// Submits staged entries without waiting, retrying only `EINTR`.
  pub(crate) fn submit_zero_retry_eintr(&mut self) -> IoResult<usize> {
    loop {
      match self.submit_and_wait(0, Some(Duration::ZERO)) {
        Err(err) if interrupted(&err) => continue,
        other => return other,
      }
    }
  }

  /// Submits what is queued, optionally waits, and reports how many entries the
  /// kernel accepted.
  ///
  /// `wait_nr` zero makes the call non-blocking. A positive relative `timeout`
  /// rides on the same enter through `IORING_ENTER_EXT_ARG` when the kernel
  /// advertises [`IORING_FEAT_EXT_ARG`]; a kernel from before 5.11 instead
  /// submits with a zero-timeout enter and honors the same deadline by polling
  /// the ring descriptor, which costs one extra system call but never returns
  /// `EINVAL` for an argument it does not know. `ETIME` reports an expired
  /// deadline in both forms, so the semantics are identical.
  pub(crate) fn submit_and_wait(
    &mut self,
    wait_nr: u32,
    timeout: Option<Duration>,
  ) -> IoResult<usize> {
    self.submit_inner(wait_nr, timeout, false)
  }

  /// Submits staged SQEs and forces `IORING_ENTER_GETEVENTS` with zero wait,
  /// flushing deferred kernel task work (`DEFER_TASKRUN`) into the CQ in one syscall.
  #[cfg(feature = "net")]
  pub(crate) fn submit_and_get_events(&mut self) -> IoResult<usize> {
    self.submit_inner(0, Some(Duration::ZERO), true)
  }

  pub(super) fn submit_inner(
    &mut self,
    wait_nr: u32,
    timeout: Option<Duration>,
    force_getevents: bool,
  ) -> IoResult<usize> {
    self.flush_sq();
    // A cached head equal to the published tail proves the kernel consumed
    // everything, because the live head lies between the two. A polled ring
    // still has to enter: its completions only appear when an enter polls the
    // device queue.
    if !force_getevents
      && self.sq_published == self.cached_sq_head
      && wait_nr == 0
      && !self.is_iopoll()
      && !self.needs_cq_flush()
    {
      return Ok(0);
    }
    let sqpoll = self.setup_flag & IORING_SETUP_SQPOLL != 0;
    let mut submitted = 0usize;
    loop {
      let before_head = if sqpoll {
        self.refresh_sq_head()
      } else {
        self.cached_sq_head
      };
      let to_submit = self.sq_published.wrapping_sub(before_head);
      let entered = match self.enter_once(to_submit, wait_nr, timeout, force_getevents) {
        Ok(n) => n,
        Err(err) if err.raw_os_error() == Some(libc::ETIME) => {
          // A timeout only ends the wait; the shared head records exactly what
          // the kernel consumed before it started waiting.
          let after_head = self.refresh_sq_head();
          submitted += after_head.wrapping_sub(before_head) as usize;
          return Ok(submitted);
        }
        // Refresh the shared head even on error so an interrupted enter that still
        // consumed SQEs keeps `cached_sq_head` accurate for non-SQPOLL rings.
        Err(err) => {
          self.refresh_sq_head();
          return Err(err);
        }
      };
      let after_head = if sqpoll {
        self.refresh_sq_head()
      } else {
        let head = before_head.wrapping_add(entered as u32);
        self.cached_sq_head = head;
        head
      };
      let accepted = after_head.wrapping_sub(before_head) as usize;
      submitted += accepted;
      let pending_now = self.sq_published.wrapping_sub(after_head);
      // A partial submit is retried only when this turn must not wait; with a
      // wait the remaining entries stay published for the next call.
      if wait_nr > 0 || !self.submit_all || pending_now == 0 || accepted == 0 {
        break;
      }
    }
    Ok(submitted)
  }

  /// Issues one `io_uring_enter` with the flags matching the current wait.
  fn enter_once(
    &mut self,
    to_submit: u32,
    wait_nr: u32,
    timeout: Option<Duration>,
    force_getevents: bool,
  ) -> IoResult<usize> {
    let sqpoll = self.setup_flag & IORING_SETUP_SQPOLL != 0;
    // A polled ring has its own kernel thread watching the shared tail, so an
    // enter only wakes a sleeping thread or waits for completions. The full
    // fence orders the tail store from `flush_sq` before the flags read, which
    // is the sequence liburing relies on to catch a thread that just parked.
    let sq_flag = if sqpoll {
      fence(Ordering::SeqCst);
      self.sq_flag_load(Ordering::Relaxed)
    } else {
      self.sq_flag_load(Ordering::Acquire)
    };
    let cq_flush = Self::flag_needs_enter(sq_flag);
    let mut flag = 0u32;
    if self.ring_registered {
      flag |= IORING_ENTER_REGISTERED_RING;
    }
    // A zero wait still needs the flag when the completion queue asked for a
    // flush or the ring polls the device queue itself.
    if force_getevents || wait_nr > 0 || cq_flush || self.is_iopoll() {
      flag |= IORING_ENTER_GETEVENTS;
    }
    if wait_nr > 0 && self.no_iowait {
      flag |= IORING_ENTER_NO_IOWAIT;
    }
    if sqpoll {
      // A sleeping thread only has to be woken when entries are waiting for it;
      // with nothing to submit the tail store above is all the kernel needs.
      if sq_flag & IORING_SQ_NEED_WAKEUP != 0 && to_submit > 0 {
        flag |= IORING_ENTER_SQ_WAKEUP;
      } else if wait_nr == 0 && !cq_flush && !force_getevents {
        return Ok(0);
      }
    }
    let timed_wait = timeout.filter(|dur| !dur.is_zero()).filter(|_| wait_nr > 0);
    let Some(dur) = timed_wait else {
      return sys_io_uring_enter(self.enter_fd, to_submit, wait_nr, flag, null(), 0);
    };
    // A kernel from before 5.11 builds the ring fine but rejects every extended
    // argument with `EINVAL`; it advertises its support through
    // `IORING_FEAT_EXT_ARG`, so a timed wait must not carry the argument
    // unconditionally. Without the feature the submission goes in with a
    // zero-timeout enter and the wait moves to the ring descriptor, which is
    // pollable exactly when a completion is queued: same deadline, one extra
    // system call, no capability change for the caller.
    if self.feat_flag & IORING_FEAT_EXT_ARG == 0 {
      // The submit-only enter keeps the flags built above, so a pending
      // completion-queue flush still happens; only the wait moves to the poll.
      let submitted = sys_io_uring_enter(self.enter_fd, to_submit, 0, flag, null(), 0)?;
      // `ETIME` on expiry is exactly what the extended form reports, so the
      // caller maps both results alike.
      Self::poll_ring_fd(self.wake_inner.ring_fd.as_raw_fd(), dur)?;
      return Ok(submitted);
    }
    let mut ts = KernelTimespec::default();
    let mut arg = IoUringGeteventArg::default();
    // The kernel widens `tv_sec` into an s64 nanosecond ktime, so the second
    // count is clamped below that product instead of wrapping into a negative
    // timeout that expires immediately.
    ts.tv_sec = dur.as_secs().min(MAX_KTIME_SEC) as i64;
    ts.tv_nsec = i64::from(dur.subsec_nanos());
    arg.ts = (&raw const ts).cast::<c_void>().addr() as u64;
    flag |= IORING_ENTER_EXT_ARG;
    sys_io_uring_enter(
      self.enter_fd,
      to_submit,
      wait_nr,
      flag,
      (&raw const arg).cast::<c_void>(),
      size_of::<IoUringGeteventArg>(),
    )
  }

  /// Waits up to `dur` for a completion on the pollable ring descriptor.
  ///
  /// This is the timed-wait fallback for a kernel without `IORING_FEAT_EXT_ARG`.
  /// The ring descriptor reports readable exactly when a completion is queued, so
  /// `poll(2)` honors the same relative deadline the extended enter argument
  /// would. `ETIME` reports the expiry, exactly like the extended enter, so the
  /// caller maps both results alike.
  fn poll_ring_fd(fd: RawFd, dur: Duration) -> IoResult<()> {
    // A sub-millisecond deadline rounds up instead of degenerating into a
    // non-blocking probe the caller would have to spin on, and a 1.x ms
    // deadline must not truncate down to 1 ms.
    let ms = dur
      .as_nanos()
      .div_ceil(NS_PER_MS)
      .max(1)
      .min(i32::MAX as u128) as libc::c_int;
    let mut pfd = libc::pollfd {
      fd,
      events: libc::POLLIN,
      revents: 0,
    };
    // SAFETY: `pfd` is one initialized poll record for the duration of the call,
    // and the timeout is a plain scalar.
    let rc = unsafe { libc::poll(&raw mut pfd, 1, ms) };
    if rc > 0 {
      return Ok(());
    }
    if rc == 0 {
      return Err(IoError::from(io::Error::from_raw_os_error(libc::ETIME)));
    }
    Err(last_os_err())
  }
}
