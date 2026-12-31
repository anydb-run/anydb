//! Feature-specific accessors of the `io_uring` driver.

#![cfg(any(feature = "fs", feature = "net", feature = "tcp", feature = "watch"))]

#[cfg(feature = "watch")]
use hio_linux_sys::watch::inotify_mux;

use super::*;

#[cfg(any(feature = "net", feature = "fs"))]
impl UringDriver {
  /// Registered fixed-descriptor slots this driver was built with.
  #[inline]
  pub fn fixed_fd_cap(&self) -> u32 {
    self.inner.borrow().fixed_fd.cap()
  }

  /// Fixed-descriptor slots currently bound to a live descriptor.
  #[inline]
  pub fn fixed_fd_live_cnt(&self) -> u32 {
    self.inner.borrow().fixed_fd.live_cnt()
  }

  /// Tolerated kernel slot clear failures observed on the cold path.
  #[inline]
  pub fn fixed_fd_clear_fail_cnt(&self) -> u64 {
    self.inner.borrow().fixed_fd.clear_fail_cnt()
  }

  /// Whether the sparse table was registered with the kernel.
  #[inline]
  pub fn fixed_fd_active(&self) -> bool {
    self.fixed_fd_on.get()
  }

  /// Operations actually submitted to the kernel with `IOSQE_FIXED_FILE`.
  #[inline]
  pub fn fixed_fd_op_cnt(&self) -> u64 {
    self.inner.borrow().ring.sq_submitted.fixed_fd
  }
}

#[cfg(all(feature = "fs", feature = "tcp"))]
impl UringDriver {
  /// Splice SQEs this loop submitted for file-to-socket transfers.
  #[inline]
  pub fn splice_submit_cnt(&self) -> u64 {
    self.inner.borrow().ring.sq_submitted.splice
  }

  /// Splice SQEs that carried `IOSQE_IO_LINK`, so each one pairs with the next
  /// entry inside a single submission round.
  #[inline]
  pub fn splice_link_cnt(&self) -> u64 {
    self.inner.borrow().ring.sq_submitted.splice_link
  }
}

#[cfg(feature = "fs")]
impl UringDriver {
  /// Disk pool of this loop, started on demand for blocking file operations.
  pub(crate) fn fs_pool(&self) -> IoResult<&Rc<FsPool>> {
    if let Some(pool) = self.fs_pool.get() {
      return Ok(pool);
    }
    let wake = self.inner.borrow().wake.clone();
    let pool = FsPool::start(wake, "hio-uring-fs")?;
    self
      .inner
      .borrow_mut()
      .aux_li
      .register(Rc::downgrade(&pool) as Weak<dyn AuxDrain>);
    self.has_aux.set(true);
    let _ = self.fs_pool.set(pool);
    self
      .fs_pool
      .get()
      .ok_or_else(|| IoError::from(io::Error::other("disk pool initialization failed")))
  }

  /// Drains auxiliary completion hooks outside the driver borrow.
  pub(super) fn drain_aux(&self) -> usize {
    if !self.has_aux.get() {
      return 0;
    }
    let mut live_li = {
      let mut inner = self.inner.borrow_mut();
      if inner.aux_li.is_empty() {
        self.has_aux.set(false);
        return 0;
      }
      let mut scratch = take(&mut inner.aux_live_li);
      inner.aux_li.upgrade_into(&mut scratch);
      scratch
    };
    if live_li.is_empty() {
      self.has_aux.set(false);
    }
    let cnt: usize = live_li.iter().map(|hook| hook.drain()).sum();
    live_li.clear();
    let mut inner = self.inner.borrow_mut();
    if inner.aux_live_li.is_empty() {
      inner.aux_live_li = live_li;
    }
    cnt
  }

  /// Records how long one inline open took.
  ///
  /// A fast open clears the streak; a slow one retires the inline path after
  /// [`SLOW_OPEN_STREAK`] of them, on the assumption that the lookup now waits
  /// on something the loop must not wait on itself.
  #[cfg(feature = "fs")]
  pub(crate) fn note_open_slow(&self, slow: bool) {
    if !slow {
      self.open_slow_streak.set(0);
      return;
    }
    let streak = self.open_slow_streak.get().saturating_add(1);
    self.open_slow_streak.set(streak);
    if streak >= SLOW_OPEN_STREAK {
      self.open_inline_off.set(true);
    }
  }
}

#[cfg(feature = "watch")]
impl UringDriver {
  /// Shared `inotify` multiplexer of this loop, opened on first watch.
  pub(crate) fn inotify_mux(&self) -> IoResult<&Rc<InotifyMux>> {
    inotify_mux(&self.inotify)
  }
}

#[cfg(any(feature = "tcp", feature = "uds"))]
impl UringDriver {
  /// Multishot accept entries currently armed in the kernel.
  #[inline]
  pub fn accept_multi_armed_cnt(&self) -> usize {
    self
      .inner
      .borrow()
      .accept_slab
      .iter()
      .filter(|(_, entry)| entry.is_armed())
      .count()
  }

  /// Whether the kernel rejected the multishot accept form on this loop.
  #[inline]
  pub fn accept_multi_off(&self) -> bool {
    self.inner.borrow().accept_multi_off
  }

  /// Multishot accept SQEs this loop submitted to the kernel.
  #[inline]
  pub fn accept_multi_submit_cnt(&self) -> u64 {
    self.inner.borrow().ring.sq_submitted.accept_multi
  }

  /// Multishot accept CQEs this loop reaped.
  #[inline]
  pub fn accept_multi_complete_cnt(&self) -> u64 {
    self.inner.borrow().accept_multi_complete_cnt
  }
}

#[cfg(feature = "tcp")]
impl UringDriver {
  /// Multishot receive entries currently armed in the kernel.
  #[inline]
  pub fn recv_multi_armed_cnt(&self) -> usize {
    self
      .inner
      .borrow()
      .recv_slab
      .iter()
      .filter(|(_, entry)| entry.is_armed())
      .count()
  }

  /// Multishot receive SQEs this loop submitted to the kernel.
  #[inline]
  pub fn recv_multi_submit_cnt(&self) -> u64 {
    self.inner.borrow().ring.sq_submitted.recv_multi
  }

  /// Multishot receive CQEs this loop reaped.
  #[inline]
  pub fn recv_multi_complete_cnt(&self) -> u64 {
    self.inner.borrow().recv_multi_complete_cnt
  }
}

#[cfg(feature = "net")]
impl UringDriver {
  /// Enables NAPI busy polling on this ring for `busy_poll_to` microseconds.
  ///
  /// Registration is opt-in and best effort: a kernel without the command
  /// reports `false` and the loop keeps its interrupt-driven completion path,
  /// while a real failure is returned unchanged. The reported network poll
  /// budget follows the accepted registration and returns to zero whenever the
  /// kernel rejects or fails the command, since this loop has no `SO_BUSY_POLL`
  /// fallback of its own.
  pub fn register_napi(&self, busy_poll_to: u32) -> IoResult<bool> {
    self.register_napi_inner(busy_poll_to, false)
  }

  /// Registers NAPI busy polling; when `strict` is true, unsupported-kernel
  /// errors (`EINVAL`/`EOPNOTSUPP`) are propagated instead of returning `Ok(false)`.
  pub(crate) fn register_napi_inner(&self, busy_poll_to: u32, strict: bool) -> IoResult<bool> {
    let mut inner = self.inner.borrow_mut();
    if let Some(reg) = inner.napi_reg {
      // A later request keeps the registration the ring really holds, so the
      // reported budget never claims a poll timeout the kernel is not using.
      inner.cfg.napi = true;
      inner.cfg.net_busy_poll_us = reg.busy_poll_to;
      return Ok(true);
    }
    let arg = IoUringNapi {
      busy_poll_to,
      // Busy polling is the point of this opt-in, so it is preferred whenever
      // the network stack can poll.
      prefer_busy_poll: 1,
      opcode: IO_URING_NAPI_REGISTER_OP,
      ..IoUringNapi::default()
    };
    // The kernel copies the previous NAPI settings back into the register arg
    // buffer on success, so keep a separate scratch copy for the syscall and
    // retain the requested settings in `inner.napi_reg`.
    let mut arg_io = arg;
    match inner
      .ring
      .register(IORING_REGISTER_NAPI, (&raw mut arg_io).cast::<c_void>(), 1)
    {
      Ok(_) => {
        inner.napi_reg = Some(arg);
        inner.cfg.napi = true;
        inner.cfg.net_busy_poll_us = busy_poll_to;
        self.napi_on.set(true);
        Ok(true)
      }
      // Only fall back to interrupt mode when the caller did not explicitly
      // request NAPI and the kernel lacks NAPI support.
      Err(err) => {
        inner.cfg.napi = false;
        inner.cfg.net_busy_poll_us = 0;
        map_napi_err(err, strict)
      }
    }
  }

  /// Submits one poll that reports `mask` events on `sock`.
  ///
  /// The entry addresses the registered index when the socket owns one and the
  /// raw descriptor otherwise, so a full table degrades transparently and a
  /// socket that never proved long-lived stays unregistered. The entry carries
  /// no reference of its own, so the caller must keep the handle alive until
  /// the poll completes.
  pub fn submit_poll_sock(&self, sock: &UringSock, mask: u32) -> IoResult<SlotKey> {
    let (fd, _) = self.sock_target(sock)?;
    let fixed_idx = self.promote_fixed(sock);
    self.submit_slot(OP_POLL_ADD, |key| {
      Sqe::prep_poll_add(fd, mask, key.encode()).with_maybe_fixed(fixed_idx)
    })
  }
}

#[cfg(feature = "net")]
#[inline]
fn map_napi_err(err: IoError, strict: bool) -> IoResult<bool> {
  if !strict && matches!(err.raw_os_error(), Some(libc::EINVAL | libc::EOPNOTSUPP)) {
    Ok(false)
  } else {
    Err(err)
  }
}

#[cfg(any(feature = "fs", feature = "tcp"))]
impl UringDriver {
  /// Idle short-path buffers held by the scratch pool.
  #[inline]
  #[cfg(feature = "fs")]
  pub fn path_scratch_idle_cnt(&self) -> usize {
    self.inner.borrow().scratch.borrow().path_idle_cnt()
  }

  /// Idle read-side scatter/gather tables held by the scratch pool.
  #[inline]
  pub fn iov_mut_scratch_idle_cnt(&self) -> usize {
    self.inner.borrow().scratch.borrow().iov_mut_idle_cnt()
  }

  /// Idle write-side scatter/gather tables held by the scratch pool.
  #[inline]
  pub fn iov_scratch_idle_cnt(&self) -> usize {
    self.inner.borrow().scratch.borrow().iov_idle_cnt()
  }
}

#[cfg(all(feature = "fs", feature = "test-support"))]
impl UringDriver {
  /// Feeds one inline-open duration sample, for white-box tests.
  #[doc(hidden)]
  #[inline]
  pub fn __note_open_slow(&self, slow: bool) {
    self.note_open_slow(slow);
  }

  /// Whether this loop retired its inline open path.
  #[doc(hidden)]
  #[inline]
  pub fn __open_inline_off(&self) -> bool {
    self.open_inline_off.get()
  }
}

/// Consecutive slow inline opens that retire the inline path, for white-box tests.
#[cfg(all(feature = "fs", feature = "test-support"))]
#[doc(hidden)]
pub const __SLOW_OPEN_STREAK: u8 = SLOW_OPEN_STREAK;
