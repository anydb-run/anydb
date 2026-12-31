//! Driver teardown and the `IoDriver` contract.

use super::*;

impl Drop for UringDriver {
  fn drop(&mut self) {
    // A wake from this thread must no longer find the loop being torn down.
    clear_active(&self.inner);
    // The disk pool joins its worker and releases its idle state; taking it
    // here drops it while the loop state and wake handle are still alive, so a
    // finished job never outlives the tables it named.
    #[cfg(feature = "fs")]
    drop(self.fs_pool.take());
    // Declared before the borrow so the wakers it collects are woken after it.
    #[cfg(feature = "signal")]
    let mut sig_waker_li = Vec::new();
    let mut inner = self.inner.borrow_mut();
    // The handler must stop touching this loop's event descriptor before the
    // wake handle or the driver state is released.
    #[cfg(feature = "signal")]
    inner.signal.borrow_mut().shutdown(&mut sig_waker_li);
    inner.wake.close();
    // Submit everything already queued, then ask the kernel to drop whatever
    // remains so orphaned buffers still get their final completion. `Drop`
    // cannot return `IoResult` and the crate forbids stderr macros; a fatal
    // submit failure aborts the bounded wait loop immediately and any still-live
    // slots are leaked and counted by `note_teardown_leak()` below.
    let mut ring_ok = inner.ring.submit_zero_retry_eintr().is_ok();
    queue_timeout_remove_li(&mut inner);
    if ring_ok {
      ring_ok = flush_cancel_li(&mut inner).is_ok();
    }
    let deadline = Instant::now() + DROP_WAIT;
    let mut waker_li = Vec::new();
    let mut release_raw_li = Vec::new();
    // Harvest whatever already completed before deciding to cancel anything,
    // so a finished request does not keep the teardown loop alive.
    reap(&mut inner, &mut waker_li, &mut release_raw_li);
    // A multishot receive, an armed/update deadline timespec, or any SQ entry
    // not yet retired by the kernel keeps kernel-visible state alive, so it
    // keeps the teardown loop alive exactly like a live slab slot does.
    let pending = |inner: &mut DriverInner| {
      inner.slab.live_slot_cnt() > 0
        || inner.has_armed_recv()
        || inner.link_ts.has_live_kernel_slot()
        || inner.ring.sq_unflushed() > 0
        || inner.ring.sq_pending_live() > 0
    };
    let mut cancel_any_sent = false;
    if ring_ok && pending(&mut inner) {
      match push_cancel_any(&mut inner) {
        Ok(sent) => cancel_any_sent = sent,
        Err(_) => ring_ok = false,
      }
    }
    while ring_ok && pending(&mut inner) && Instant::now() < deadline {
      match inner.ring.submit_and_wait(1, Some(DROP_POLL)) {
        Ok(_) => {}
        Err(err) if err.raw_os_error() == Some(libc::EINTR) => {}
        Err(_) => break,
      }
      reap(&mut inner, &mut waker_li, &mut release_raw_li);
      // An unsent per-key cancel or timeout removal still has to reach the
      // kernel, but the blanket cancel is submitted once: repeating it after
      // every CQE would spin on the same pending requests.
      if !inner.cancel_li.is_empty() || !inner.timeout_remove_li.is_empty() {
        queue_timeout_remove_li(&mut inner);
        if flush_cancel_li(&mut inner).is_err() {
          break;
        }
      }
      if pending(&mut inner) && !cancel_any_sent {
        match push_cancel_any(&mut inner) {
          Ok(sent) => cancel_any_sent = sent,
          Err(_) => break,
        }
      }
    }
    // The ring registrations always leave the kernel. Slot pages and armed
    // deadline timespecs are different: a request the kernel refused to cancel,
    // an active SQPOLL worker, or a queued SQE after a failed submit may still
    // read inline buffers or `link_ts` pointers, and the ring descriptor stays
    // open past this driver when a wake handle cloned from it is still alive.
    // Freeing those tables under the kernel would be a use-after-free, so any
    // table with remaining kernel-accessible slots or live SQ entries is leaked
    // deliberately and counted by `note_teardown_leak()`.
    let live_cnt = inner.slab.live_slot_cnt();
    let sq_live = inner.ring.sq_unflushed() > 0 || inner.ring.sq_pending_live() > 0;
    let slab_live = live_cnt > 0 || sq_live;
    let link_live = inner.link_ts.has_live_kernel_slot() || sq_live;
    let mut leaked_waker_li = Vec::new();
    let leak_slab = if slab_live {
      // The parked wakers are owner-side state: they leave the leaked pages here
      // and are dropped outside the borrow, so the tasks they name are released
      // even though the pages survive for the kernel.
      inner.slab.take_waker_li(&mut leaked_waker_li);
      // The replacement table keeps the drop path free of a fresh allocation.
      let slab = take(&mut inner.slab);
      inner.slab = PagedSlab::with_min_keep_page(0);
      Some(slab)
    } else {
      None
    };
    let leak_raw = slab_live.then(|| take(&mut inner.deferred_raw_li));
    let leak_link_ts = link_live.then(|| take(&mut inner.link_ts));
    if slab_live || link_live {
      note_teardown_leak();
    }
    drop(inner);
    if let Some(slab) = leak_slab {
      forget(slab);
    }
    if let Some(raw_li) = leak_raw {
      forget(raw_li);
    }
    if let Some(ts) = leak_link_ts {
      forget(ts);
    }
    // Descriptor references, fixed-table indices and parked waiters queued by a
    // reclaim under the teardown borrow are settled now, while the descriptor
    // tables are still alive.
    #[cfg(feature = "net")]
    drain_pending_fd_release();
    #[cfg(any(feature = "net", feature = "fs"))]
    drain_pending_fixed_release();
    #[cfg(any(feature = "tcp", feature = "uds"))]
    drain_parked_waker_li();
    // The tasks these wakers belong to are being torn down with the loop, so
    // the handles are dropped rather than scheduled, and only after the cell
    // borrow is gone so a waker destructor cannot re-enter it.
    drop(waker_li);
    drop(leaked_waker_li);
    drop(release_raw_li);
    // A signal waiter is different: its waker was parked on a watch this
    // teardown released, so it is woken to observe that release instead of being
    // left parked forever. The borrow above ended, so a woken task may re-enter
    // the loop safely.
    #[cfg(feature = "signal")]
    for waker in sig_waker_li {
      waker.wake();
    }
  }
}

impl IoDriver for UringDriver {
  type Wake = UringWake;

  /// Completion backend: every capability the compiled feature set promises.
  ///
  /// [`IoDriver::cap`] downgrades the entries the kernel probe rejects, so this
  /// value is the upper bound the loop can ever advertise.
  const CAP: Cap = Cap::new(ReactorKind::IoUring)
    .with_direct_io(cfg!(feature = "fs"))
    .with_fixed_fd(cfg!(any(feature = "net", feature = "fs")))
    .with_fixed_buf(cfg!(feature = "fs"))
    .with_ktls(cfg!(all(feature = "tcp", feature = "ktls")))
    .with_send_file(cfg!(all(feature = "fs", feature = "tcp")))
    .with_uds_pass(cfg!(feature = "uds"))
    .with_shm(cfg!(feature = "shm"))
    .with_watch(cfg!(feature = "watch"))
    .with_mount_watch(cfg!(feature = "watch"))
    .with_proc_spawn(cfg!(feature = "proc"))
    .with_tty(cfg!(feature = "tty"))
    .with_sqpoll(true)
    .with_iopoll(cfg!(feature = "fs"))
    .with_napi(cfg!(feature = "net"))
    .with_signal(CAP_SIGNAL);

  /// Effective capabilities after the ring probe.
  ///
  /// An entry can be missing for four reasons: the kernel does not advertise
  /// the opcode through its operation table, it refused the corresponding setup
  /// flag, it rejected the NAPI registration, or the fixed-descriptor table was
  /// never registered. Each degrades only its own flag instead of leaving the
  /// caller to discover it later.
  fn cap(&self) -> Cap {
    let signal = CAP_SIGNAL;
    let direct_io = Self::CAP.direct_io;
    // The accepted setup flags and the live NAPI registration decide which
    // polled capabilities are in force; a rejected request reports `false`,
    // and the compile-time promise stays the upper bound. The registration
    // cells are written once at their transition, so this read never takes
    // the driver borrow.
    let sqpoll = Self::CAP.sqpoll && self.setup_flag & IORING_SETUP_SQPOLL != 0;
    let iopoll = Self::CAP.iopoll && self.setup_flag & IORING_SETUP_IOPOLL != 0;
    #[cfg(feature = "net")]
    let napi = Self::CAP.napi && self.napi_on.get();
    #[cfg(not(feature = "net"))]
    let napi = false;

    // The fixed-descriptor fast path is only in force once the sparse table was
    // actually registered with the kernel; a zero capacity or a rejected
    // registration leaves every entry on the raw-descriptor form.
    #[cfg(any(feature = "net", feature = "fs"))]
    let fixed_fd = Self::CAP.fixed_fd && self.fixed_fd_on.get();
    #[cfg(not(any(feature = "net", feature = "fs")))]
    let fixed_fd = false;

    #[cfg(feature = "fs")]
    // Fixed buffers are usable only when the kernel implements both fixed
    // transfer opcodes the file layer submits.
    let fixed_buf =
      self.supports_op(op_code::OP_READ_FIXED) && self.supports_op(op_code::OP_WRITE_FIXED);
    #[cfg(not(feature = "fs"))]
    let fixed_buf = Self::CAP.fixed_buf;

    #[cfg(all(feature = "fs", feature = "tcp"))]
    // The file-to-socket transfer runs through `IORING_OP_SPLICE`.
    let send_file = self.supports_op(op_code::OP_SPLICE);
    #[cfg(not(all(feature = "fs", feature = "tcp")))]
    let send_file = Self::CAP.send_file;

    Cap {
      signal,
      direct_io,
      fixed_fd,
      fixed_buf,
      send_file,
      sqpoll,
      iopoll,
      napi,
      ..Self::CAP
    }
  }

  fn flush_submit(&self) -> IoResult<usize> {
    let mut waker_li = self.waker_buf_li.take();
    let mut release_raw_li = self.release_raw_buf_li.take();
    let res = {
      let mut inner = self.inner.borrow_mut();
      // A listener or managed pool that parked since the last turn leaves its
      // multishot entry staged; pumping before the flush lets one enter publish
      // it together with every cancel and every staged user entry.
      #[cfg(any(feature = "tcp", feature = "uds"))]
      inner.pump_multi_accept()?;
      #[cfg(feature = "tcp")]
      inner.pump_multi_recv()?;
      #[cfg(all(feature = "udp", feature = "tcp"))]
      inner.pump_multi_recvmsg(&mut waker_li)?;
      // This queues every pending cancel and removal and submits them together
      // with the staged user entries, so nothing survives this call in
      // userspace.
      queue_timeout_remove_li(&mut inner);
      let submitted = flush_cancel_li(&mut inner);
      inner.reclaim_msg_targets();
      inner.drain_release_fd_li();
      reap(&mut inner, &mut waker_li, &mut release_raw_li);
      #[cfg(feature = "signal")]
      drain_signal(&mut inner, &mut waker_li);
      submitted
    };
    self.settle_turn(waker_li, release_raw_li);
    #[cfg(feature = "fs")]
    let aux_cnt = self.drain_aux();
    #[cfg(not(feature = "fs"))]
    let aux_cnt = 0usize;
    res.map(|n| n + aux_cnt)
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    #[cfg(feature = "fs")]
    let aux_before = self.drain_aux();
    #[cfg(not(feature = "fs"))]
    let aux_before = 0usize;
    let wait_timeout = if aux_before != 0 {
      Some(Duration::ZERO)
    } else {
      timeout
    };
    let mut waker_li = self.waker_buf_li.take();
    let mut release_raw_li = self.release_raw_buf_li.take();
    let res = {
      let mut inner = self.inner.borrow_mut();
      let out = submit_wait_inner(&mut inner, wait_timeout, &mut waker_li, &mut release_raw_li);
      inner.drain_release_fd_li();
      out
    };
    self.settle_turn(waker_li, release_raw_li);
    #[cfg(feature = "fs")]
    let aux_after = self.drain_aux();
    #[cfg(not(feature = "fs"))]
    let aux_after = 0usize;
    res.map(|n| n + aux_before + aux_after)
  }

  fn reclaim_idle(&self) {
    let now_ns = mono_now_ns();
    #[cfg(feature = "fs")]
    if let Some(pool) = self.fs_pool.get() {
      // The disk pool owns its own idle caches; reclaiming them here is what
      // lets a quiet loop release the buffers a burst left behind.
      pool.reclaim_idle(now_ns);
    }
    if self.waker_buf_dirty.get() {
      // The settle path emptied the list, so only its capacity decides whether
      // keeping the allocation is worth the idle memory.
      let buf = self.waker_buf_li.take();
      if buf.capacity() <= SCRATCH_KEEP {
        self.waker_buf_li.set(buf);
      }
      self.waker_buf_dirty.set(false);
    }
    if self.release_raw_dirty.get() {
      let buf = self.release_raw_buf_li.take();
      if buf.capacity() <= SCRATCH_KEEP {
        self.release_raw_buf_li.set(buf);
      }
      self.release_raw_dirty.set(false);
    }
    #[cfg(not(feature = "net"))]
    {
      let mut inner = self.inner.borrow_mut();
      inner.slab.reclaim_idle(now_ns);
      shrink_scratch(&mut inner);
    }
    #[cfg(feature = "net")]
    {
      // Dead hooks are pruned while the cell is borrowed, but every callback
      // runs after the borrow ends so a hook may re-enter the driver.
      let hook_li = {
        let mut inner = self.inner.borrow_mut();
        inner.slab.reclaim_idle(now_ns);
        shrink_scratch(&mut inner);
        let hook_li = inner.reclaim_li.upgrade_all();
        inner.reclaim_li.reclaim_idle_with(SCRATCH_KEEP);
        hook_li
      };
      for hook in &hook_li {
        hook.on_reclaim(now_ns);
      }
    }
  }

  fn has_dirty_reclaim(&self) -> bool {
    let waker_dirty = self.waker_buf_dirty.get();
    let raw_dirty = self.release_raw_dirty.get();
    let inner = self.inner.borrow();
    // A page is only reclaimable above the keep floor the live slots and the
    // configured minimum imply; an idle table whose pages are all kept reports
    // clean, so a loop without timers may sleep unbounded.
    let slab_dirty = inner.slab.has_reclaimable();
    #[cfg(feature = "net")]
    let hook_dirty = inner.reclaim_li.has_reclaim();
    #[cfg(not(feature = "net"))]
    let hook_dirty = false;
    #[cfg(any(feature = "fs", feature = "tcp"))]
    let scratch_dirty = inner.scratch.borrow().is_dirty();
    #[cfg(not(any(feature = "fs", feature = "tcp")))]
    let scratch_dirty = false;
    #[cfg(feature = "fs")]
    let aux_dirty = inner.aux_live_li.capacity() > SCRATCH_KEEP;
    #[cfg(not(feature = "fs"))]
    let aux_dirty = false;
    // The deferral table grows to the highest slot index ever used; once no
    // token waits in it, the idle pass can release the allocation.
    let deferred_dirty =
      inner.deferred_raw_li.capacity() > SCRATCH_KEEP && inner.deferred_live_cnt == 0;
    drop(inner);
    #[cfg(feature = "fs")]
    let pool_dirty = self
      .fs_pool
      .get()
      .is_some_and(|pool| pool.has_dirty_reclaim());
    #[cfg(not(feature = "fs"))]
    let pool_dirty = false;
    slab_dirty
      || hook_dirty
      || scratch_dirty
      || aux_dirty
      || deferred_dirty
      || waker_dirty
      || raw_dirty
      || pool_dirty
  }

  fn local_wake(&self) -> Self::Wake {
    self.inner.borrow().wake.clone()
  }
}
