//! Completion-port turn, driver contract and teardown.

use super::{
  table::{sync_page_addr, trim_scratch},
  *,
};

impl Drop for WinDriver {
  fn drop(&mut self) {
    // Wait futures dropped while the cell was borrowed still own kernel
    // handles; settle them while the port is open so a cancelled pipe read
    // reports the completion that releases its record.
    #[cfg(feature = "watch")]
    drain_defer_wait(self);
    // Wake handles may outlive the loop; a later wake must not touch the port
    // once this loop is gone.
    self.inner.borrow().wake.close();
    // Console subscriptions die with the loop, so the process-wide registry
    // stops waking it. Any waker handed back is dropped after the cell borrow.
    #[cfg(feature = "signal")]
    {
      let signal_waker_li = self.inner.borrow_mut().signal.shutdown();
      drop(signal_waker_li);
    }
    // An offload worker may still push a completion record or park until it is
    // told to stop, so the loop drops its handle before the drain loop. The
    // drop closes the job pipe and joins the worker when this handle is the
    // last one, detaching it past a bounded wait so a worker parked in a
    // redirector call never blocks shutdown for long; the wake gate is already
    // closed, so its remaining wakes stay in user space. Dropping here also
    // happens outside the cell borrow, so the worker may re-enter the driver on
    // its exit path.
    #[cfg(any(feature = "fs", feature = "watch"))]
    let offload = self.inner.borrow_mut().offload.take();
    #[cfg(any(feature = "fs", feature = "watch"))]
    drop(offload);
    // Every abandoned operation was cancelled when its future was dropped, so
    // only the completions of those cancellations are still owed. A ring entry
    // queued but not yet submitted must reach the kernel once so its
    // completion can arrive during the drain.
    #[cfg(feature = "fs")]
    if let Some(ring) = self.inner.borrow_mut().ioring.as_mut() {
      let _ = ring.flush_submit();
    }
    let deadline = Instant::now() + ORPHAN_DRAIN_BOUND;
    let mut entry_buf = [MaybeUninit::<OVERLAPPED_ENTRY>::uninit(); HARVEST_CAP];
    loop {
      let (iocp, pending_cnt) = {
        let inner = self.inner.borrow();
        #[cfg(feature = "watch")]
        let watch_cnt = inner.wait_table.len();
        #[cfg(not(feature = "watch"))]
        let watch_cnt = 0usize;
        (inner.wake.iocp_raw(), inner.orphan.len() + watch_cnt)
      };
      if pending_cnt == 0 {
        break;
      }
      let left = deadline.saturating_duration_since(Instant::now());
      if left.is_zero() {
        break;
      }
      let mut recv_cnt = 0u32;
      // SAFETY: `iocp` is the live port of this driver, `entry_buf` holds
      // `HARVEST_CAP` writable entries for the duration of the call, and the
      // wait is clamped below `INFINITE`.
      let ok = unsafe {
        GetQueuedCompletionStatusEx(
          iocp,
          entry_buf.as_mut_ptr().cast(),
          HARVEST_CAP as u32,
          &raw mut recv_cnt,
          wait_ms(Some(left), true),
          0,
        )
      };
      if ok == 0 {
        let err = IoError::from(io::Error::last_os_error());
        if err.raw_os_error() != Some(WAIT_TIMEOUT as i32) {
          break;
        }
        continue;
      }
      let cnt = (recv_cnt as usize).min(HARVEST_CAP);
      // SAFETY: the kernel initialized the first `cnt` entries of `entry_buf`,
      // reported no more than the slots it was given, and the buffer lives
      // until every entry has been inspected.
      let entry_li = unsafe { from_raw_parts(entry_buf.as_ptr().cast::<OVERLAPPED_ENTRY>(), cnt) };
      // A waker installed by a future must not run while the driver is being
      // dropped, so the batch is harvested with both lists dropped instead of
      // being woken.
      let harvest = self.harvest_entry_li(entry_li);
      drop(harvest.dropped_li);
      drop(harvest.waker_li);
    }
    // An operation the kernel refuses to cancel would write through its overlay
    // after this driver is gone, so the slots and their payloads are leaked
    // deliberately instead of being released under the kernel. The leak runs at
    // most once per loop and is counted, so a kernel that lost a cancellation is
    // observable instead of silently costing memory.
    let mut inner = self.inner.borrow_mut();
    #[cfg(feature = "watch")]
    let watch_pending = inner.wait_table.len() != 0;
    #[cfg(not(feature = "watch"))]
    let watch_pending = false;
    if inner.orphan.is_empty() && inner.slab.live_slot_cnt() == 0 && !watch_pending {
      return;
    }
    TEARDOWN_LEAK_CNT.fetch_add(1, Ordering::Relaxed);
    // The leaked pages must stay valid for the kernel, but the wakers parked in
    // them belong to tasks, which are owner-side state. They leave the pages
    // here and drop after the borrow, so those tasks are released even though
    // their slots survive. `TEARDOWN_LEAK_CNT` counts leaked loops, not wakers:
    // one loop increments it at most once however many tasks were parked.
    let mut leaked_waker_li = Vec::new();
    let mut slab = mem::replace(&mut inner.slab, PagedSlab::with_min_keep_page(0));
    slab.take_waker_li(&mut leaked_waker_li);
    let orphan = mem::replace(&mut inner.orphan, OrphanTable::new());
    // A pipe read whose cancellation never reported still owns its boxed
    // `OVERLAPPED`, so the wait table is leaked with it instead of being
    // freed under the kernel.
    #[cfg(feature = "watch")]
    let mut wait_table = mem::replace(&mut inner.wait_table, WaitPacketTable::new());
    #[cfg(feature = "watch")]
    wait_table.take_waker_li(&mut leaked_waker_li);
    // A ring that still has an operation in flight must not close its handle
    // either, so it is leaked alongside the slots it may still write through.
    #[cfg(feature = "fs")]
    let ioring = inner.ioring.take();
    drop(inner);
    mem::forget(slab);
    mem::forget(orphan);
    #[cfg(feature = "watch")]
    mem::forget(wait_table);
    #[cfg(feature = "fs")]
    mem::forget(ioring);
    // Dropped rather than woken: the loop is gone, so a wake could only make the
    // task observe a dead driver, while dropping releases its handle and the
    // task ends with its own cancellation.
    drop(leaked_waker_li);
  }
}

impl IoDriver for WinDriver {
  type Wake = WinWake;

  const CAP: Cap = Cap::new(ReactorKind::Iocp)
    // `FILE_FLAG_NO_BUFFERING` opens and transfers need no probe: the kernel
    // enforces the sector alignment itself.
    .with_direct_io(cfg!(feature = "fs"))
    // `TransmitFile` moves file bytes into a socket without leaving kernel
    // space.
    .with_send_file(cfg!(all(feature = "tcp", feature = "fs")))
    // USO carries the send-side offload; a provider that rejects it falls back
    // to one plain datagram per segment.
    // URO carries the receive-side coalescing; a provider that rejects
    // `UDP_RECV_MAX_COALESCED_SIZE` keeps delivering one record per datagram.
    .with_uds_pass(cfg!(feature = "uds"))
    .with_shm(cfg!(feature = "shm"))
    .with_watch(cfg!(feature = "watch"))
    .with_mount_watch(cfg!(feature = "watch"))
    .with_proc_spawn(cfg!(feature = "proc"))
    .with_tty(cfg!(feature = "tty"))
    .with_signal(SIGNAL_CAP);

  fn flush_submit(&self) -> IoResult<usize> {
    // Watches dropped during a waker or a completion callback settled their
    // kernel handles here, before the next submission.
    #[cfg(feature = "watch")]
    drain_defer_wait(self);
    // Every overlapped submission of this backend posts its own record, so a
    // flush only gives the auxiliary pools, the signal registry and the ring
    // queue their chance.
    let _ = self.drain_aux();
    #[cfg(feature = "signal")]
    let _ = self.drain_signal();
    #[cfg(feature = "fs")]
    {
      let mut inner = self.inner.borrow_mut();
      if let Some(err) = inner.ioring_err.take() {
        return Err(err);
      }
      if let Some(ring) = inner.ioring.as_mut() {
        return Ok(ring.flush_submit()? as usize);
      }
    }
    Ok(0)
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    // Settle the wait futures dropped while a previous turn held the cell.
    #[cfg(feature = "watch")]
    drain_defer_wait(self);
    let zero_timeout = timeout.is_some_and(|dur| dur.is_zero());
    let mut done = self.drain_aux();
    // A delivery raised before this turn must complete the turn instead of
    // letting the loop sleep through it.
    #[cfg(feature = "signal")]
    {
      done += self.drain_signal();
    }
    #[cfg(feature = "fs")]
    {
      let mut inner = self.inner.borrow_mut();
      if let Some(err) = inner.ioring_err.take() {
        return Err(err);
      }
      if let Some(ring) = inner.ioring.as_mut() {
        // A queued ring entry must reach the kernel before the turn decides to
        // sleep, otherwise its completion could not arrive at all. The flush
        // never waits on the ring: its completions arrive at the private port
        // through the wait completion packet, so the port wait below already
        // covers IoRing, network and wake events with the caller's exact
        // timeout. Blocking here would hold a turn that an auxiliary or signal
        // event, a wake or a sub-millisecond timeout has already completed.
        ring.flush_submit()?;
      }
    }
    // A notification that raced with this reset already covers the turn, a
    // non-blocking turn must not sleep, and a turn that drained auxiliary work
    // must not sleep either. Only a turn that may sleep touches the awake flag
    // at all, so a polling turn costs neither an atomic swap nor a store; the
    // `NOTIFIED` bit a sender raised during such a turn survives into the next
    // turn that may sleep. The handle is used through the cell borrow instead of
    // a clone, so the turn never bumps the wake reference count and no borrow is
    // held across the syscall.
    let may_block = done == 0 && !zero_timeout;
    let (iocp, block) = {
      let inner = self.inner.borrow();
      #[cfg(feature = "watch")]
      let watch_pending = inner.wait_table.len() != 0;
      #[cfg(not(feature = "watch"))]
      let watch_pending = false;
      // A turn that drained local work and owns no in-flight slot has nothing
      // left to wait for, so it returns without touching the flag: `done > 0`
      // already made `may_block` false, which rules out both stores below.
      if done > 0 && inner.slab.live_slot_cnt() == 0 && inner.orphan.is_empty() && !watch_pending {
        return Ok(done);
      }
      let notified = may_block && inner.wake.reset_to_idle();
      let block = may_block && !notified;
      // `reset_to_idle` replaced the whole state word with `IDLE`, so a turn
      // that claimed a raced notification must restore `AWAKE` before the
      // non-blocking syscall below: otherwise every sender that lands inside
      // that call pays a post against a loop that is already running.
      if notified {
        inner.wake.set_awake();
      }
      (inner.wake.iocp_raw(), block)
    };
    let mut entry_buf = [MaybeUninit::<OVERLAPPED_ENTRY>::uninit(); HARVEST_CAP];
    let mut recv_cnt = 0u32;
    // SAFETY: `iocp` is the live port of this driver, `entry_buf` holds
    // `HARVEST_CAP` writable entries for the duration of the call, and the wait
    // is either zero, `INFINITE` or clamped below it.
    let ok = unsafe {
      GetQueuedCompletionStatusEx(
        iocp,
        entry_buf.as_mut_ptr().cast(),
        HARVEST_CAP as u32,
        &raw mut recv_cnt,
        wait_ms(timeout, block),
        0,
      )
    };
    // The loop is running again the moment the syscall returns, so a turn that
    // may have slept restores the awake state even on an error path. A turn that
    // never reset the flag has nothing to restore.
    if block {
      self.inner.borrow().wake.set_awake();
    }
    if ok == 0 {
      let err = IoError::from(io::Error::last_os_error());
      if err.raw_os_error() == Some(WAIT_TIMEOUT as i32) {
        done += self.drain_aux();
        #[cfg(feature = "signal")]
        {
          done += self.drain_signal();
        }
        return Ok(done);
      }
      return Err(err);
    }
    let cnt = (recv_cnt as usize).min(HARVEST_CAP);
    // SAFETY: the kernel initialized the first `cnt` entries of `entry_buf`,
    // reported no more than the slots it was given, and the buffer lives until
    // every entry has been inspected.
    let entry_li = unsafe { from_raw_parts(entry_buf.as_ptr().cast::<OVERLAPPED_ENTRY>(), cnt) };
    done += self.finish_harvest(self.harvest_entry_li(entry_li));
    done += self.drain_aux();
    // The handler may have run while this turn was inside the kernel call.
    #[cfg(feature = "signal")]
    {
      done += self.drain_signal();
    }
    Ok(done)
  }

  fn reclaim_idle(&self) {
    let now_ns = mono_now_ns();
    let mut live_li = {
      let mut inner = self.inner.borrow_mut();
      if inner.slab.reclaim_idle(now_ns) > 0 {
        sync_page_addr(&mut inner);
      }
      inner.orphan.trim();
      inner.aux_drain.reclaim_idle_with(IDLE_AUX_CAP);
      inner.reclaim_hook.reclaim_idle_with(IDLE_AUX_CAP);
      trim_scratch(&mut inner.waker_buf);
      trim_scratch(&mut inner.dropped_buf);
      // The hooks are upgraded while the cell is borrowed; each callback then
      // runs after the borrow ends, so a hook may enter the driver again.
      inner.reclaim_hook.take_live()
    };
    for hook in &live_li {
      hook.on_reclaim(now_ns);
    }
    // The handles drop and the scratch buffer returns outside the cell borrow,
    // so a hook that re-entered the driver is not overwritten.
    live_li.clear();
    self.inner.borrow_mut().reclaim_hook.give_back(live_li);
  }

  fn has_dirty_reclaim(&self) -> bool {
    let inner = self.inner.borrow();
    // A page is only reclaimable above the keep floor the live slots and the
    // configured minimum imply; an idle table whose pages are all kept reports
    // clean. A live pool hook likewise reports clean once it returned every
    // arena, so an idle loop without timers may keep a `None` timeout.
    inner.slab.has_reclaimable()
      || inner.reclaim_hook.has_reclaim()
      || inner.aux_drain.has_idle_capacity_with(IDLE_AUX_CAP)
      || inner.reclaim_hook.has_idle_capacity_with(IDLE_AUX_CAP)
      || inner.waker_buf.capacity() > IDLE_AUX_CAP
      || inner.dropped_buf.capacity() > IDLE_AUX_CAP
  }

  #[inline]
  fn raw_poll_handle(&self) -> Option<usize> {
    Some(self.iocp_raw() as usize)
  }

  fn local_wake(&self) -> WinWake {
    self.inner.borrow().wake.clone()
  }
}
