//! Per-core driver state: the ring, the slot table and the descriptor tables.
//!
//! One core owns one [`DriverInner`]; the driver surface in the parent module
//! borrows it for the duration of a turn, so every helper here assumes the cell
//! is already borrowed by the caller.

#[cfg(feature = "net")]
use std::mem::replace;

use hio_posix::err::interrupted;

use super::*;
use crate::wake::WakeInner;
#[cfg(feature = "net")]
use crate::{fixedfd::NO_FIXED_IDX, net::NO_FD_SLOT};

/// Submission-queue flush attempts allowed before abandoning a slot overlay.
///
/// A bounded retry absorbs an interrupted enter without spinning.
pub(crate) const ABANDON_FLUSH_TRY_MAX: usize = 8;

/// One owned socket descriptor held by the driver instead of a per-socket
/// allocation.
///
/// `ref_cnt` counts the handle plus every operation token that keeps the
/// descriptor open, so a cancelled request never lets the kernel close or reuse
/// the number under a completion that has not been harvested yet.
#[cfg(feature = "net")]
pub(crate) struct FdEntry {
  /// Descriptor the entry owns, closed when the last reference leaves.
  fd: OwnedFd,
  /// Handle and in-flight operation tokens that still reference the entry.
  ref_cnt: u32,
  /// Completion identifier of the multishot entry bound to this descriptor, or
  /// zero when it owns none.
  ///
  /// One descriptor joins at most one multishot entry at a time, so the close
  /// path and the first poll both reach the entry through the slot table in
  /// constant time instead of scanning every multishot slab.
  #[cfg(any(feature = "tcp", feature = "uds"))]
  pub(crate) multi_udata: u64,
}

/// One registered fixed-buffer range: low address, high address, prefix high
/// bound of every range sorted up to this one, and its kernel table index.
#[cfg(any(feature = "fs", feature = "tcp", feature = "udp"))]
pub(crate) type FixedBufRange = (u64, u64, u64, u16);

/// State owned by one core thread.
pub(crate) struct DriverInner {
  /// Kernel ring.
  pub(crate) ring: RawRing,
  /// Slots for operations in flight.
  pub(crate) slab: PagedSlab,
  /// Signal watches owned by this loop.
  ///
  /// Declared before `wake` so its fallback drop runs while the event
  /// descriptor can still be open.
  #[cfg(feature = "signal")]
  pub(crate) signal: Rc<RefCell<LinuxSignalState>>,
  /// Whether any signal handle currently watches a signal.
  ///
  /// Cached so a turn without a watch skips the state borrow entirely; it is
  /// refreshed whenever a watch is armed, released or drained.
  #[cfg(feature = "signal")]
  pub(crate) signal_armed: bool,
  /// Cross-thread wake handle owned by this loop.
  pub(crate) wake: UringWake,
  /// Geometry this driver was built with.
  pub(crate) cfg: DriverCfg,
  /// Cancellation identifiers waiting for submission queue room.
  pub(crate) cancel_li: Vec<u64>,
  /// Standalone deadlines waiting for a `TIMEOUT_REMOVE` submission slot.
  pub(crate) timeout_remove_li: Vec<u64>,
  /// Target wake handles kept alive until their queued `OP_MSG_RING` SQEs are
  /// consumed by the kernel, preventing `ring_fd` close/reuse before lookup.
  pub(crate) pending_msg_target_li: Vec<Arc<WakeInner>>,
  /// Owner tokens whose slot overlay the kernel still reads.
  ///
  /// A dropped future leaves the inline table in the slot context, so its
  /// buffer token cannot be stored there; it waits here until the slot is
  /// released and is then dropped outside every cell borrow.
  pub(crate) deferred_raw_li: DeferredRaw,
  /// Tokens currently waiting in [`DriverInner::deferred_raw_li`].
  ///
  /// Kept in lockstep by [`DriverInner::defer_raw`] and [`take_deferred_raw`],
  /// so the idle pass can decide over the whole deferral table in constant time
  /// instead of scanning it.
  pub(crate) deferred_live_cnt: usize,
  /// Path and scatter/gather buffers reused across file and TCP operations.
  #[cfg(any(feature = "fs", feature = "tcp"))]
  pub(crate) scratch: PoolRef,
  /// Whether the internal wake poll is armed in the kernel.
  pub(crate) wake_armed: bool,
  /// Whether the armed wake poll is the multishot form.
  pub(crate) wake_poll_multi: bool,
  /// Cross-core `MSG_RING` wakes this loop reaped.
  pub(crate) msg_wake_cnt: u64,
  /// Event-descriptor wake polls this loop reaped.
  pub(crate) event_wake_cnt: u64,
  /// Multishot accept completions this loop reaped.
  #[cfg(any(feature = "tcp", feature = "uds"))]
  pub(crate) accept_multi_complete_cnt: u64,
  /// Zero-copy send completions (including notifications) this loop reaped.
  #[cfg(feature = "tcp")]
  pub(crate) send_zc_complete_cnt: u64,
  /// Multishot receive completions this loop reaped.
  #[cfg(feature = "tcp")]
  pub(crate) recv_multi_complete_cnt: u64,
  /// Linked deadline completions this loop reaped.
  pub(crate) link_timeout_complete_cnt: u64,
  /// Sparse fixed-descriptor table shared by the sockets and files of this loop.
  #[cfg(any(feature = "net", feature = "fs"))]
  pub(crate) fixed_fd: FixedFdTable,
  /// Owned descriptors of the sockets this loop adopted, indexed by the `u32`
  /// slot each handle stores.
  ///
  /// The table replaces a per-socket `Rc<OwnedFd>` allocation: one contiguous
  /// entry per socket keeps an idle connection off the allocator entirely.
  #[cfg(feature = "net")]
  pub(crate) fd_slab: Slab<FdEntry>,
  /// Async `sock_settle_detach` waiters indexed by `fd_slab` slot (empty => 0 alloc).
  #[cfg(feature = "net")]
  pub(crate) detach_wait_li: Vec<(u32, Waker)>,
  /// Fixed-table indices waiting for the SQ to flush before release.
  #[cfg(any(feature = "net", feature = "fs"))]
  pub(crate) release_fd_li: Vec<u32>,
  /// Registered auxiliary drains (e.g. threadpool completions).
  #[cfg(feature = "fs")]
  pub(crate) aux_li: WeakHookList<dyn AuxDrain>,
  /// Reusable scratch vector holding upgraded auxiliary drains per turn.
  #[cfg(feature = "fs")]
  pub(crate) aux_live_li: Vec<Rc<dyn AuxDrain>>,
  /// Whether user buffers are currently registered as fixed buffers.
  #[cfg(any(feature = "fs", feature = "tcp", feature = "udp"))]
  pub(crate) fixed_buf_registered: bool,
  /// Byte range of every registered fixed buffer, sorted by low address.
  ///
  /// Each entry is `(lo, hi, prefix_max_hi, orig_idx)`; the original slot index
  /// is kept so a range lookup answers the kernel table index after the sort,
  /// and the running high-address bound lets an overlapping table stop a
  /// backward scan as soon as no earlier slot can cover the payload.
  #[cfg(any(feature = "fs", feature = "tcp", feature = "udp"))]
  pub(crate) fixed_buf_range_li: Vec<FixedBufRange>,
  /// Whether any two registered buffers overlap, so a lookup may have to scan
  /// back past the slot holding the first byte.
  #[cfg(any(feature = "fs", feature = "tcp", feature = "udp"))]
  pub(crate) fixed_buf_overlap: bool,
  /// Idle-memory hooks registered by pools owned by this loop.
  #[cfg(feature = "net")]
  pub(crate) reclaim_li: WeakHookList<dyn ReclaimHook>,
  /// Next provided buffer group identifier to hand out.
  #[cfg(feature = "tcp")]
  pub(crate) next_bgid: u16,
  /// Group identifiers of unregistered rings, available for reuse.
  #[cfg(feature = "tcp")]
  pub(crate) free_bgid: Rc<RefCell<Vec<u16>>>,
  /// Provided buffer rings registered by pools owned by this loop.
  #[cfg(feature = "tcp")]
  pub(crate) pbuf_ring_li: Vec<Weak<PbufRing>>,
  /// Provided buffer rings of this loop with an unpublished producer tail.
  ///
  /// A ring raises the count once its tail becomes pending and lowers it on the
  /// flush, so a turn without managed receives skips the weak-upgrade walk of
  /// `pbuf_ring_li` entirely. The counter is single-core state, so it needs no
  /// atomic update.
  #[cfg(feature = "tcp")]
  pub(crate) pbuf_tail_dirty: Rc<Cell<u32>>,
  /// Pipe pairs `(read_end, write_end, chunk_cap)` kept alive across splices.
  #[cfg(all(feature = "fs", feature = "tcp"))]
  pub(crate) splice_pipe_li: Vec<(OwnedFd, OwnedFd, u64)>,
  /// Multishot accept entries owned by the listeners of this loop.
  #[cfg(any(feature = "tcp", feature = "uds"))]
  pub(crate) accept_slab: GenSlab<MultiAccept>,
  /// Whether the kernel rejected the multishot accept form on this loop.
  ///
  /// The rejection describes the kernel, not one listener, so a single
  /// `EINVAL` or `EOPNOTSUPP` retires the form for every listener of the loop
  /// and each accept falls back to the single-shot entry without paying another
  /// probe submission.
  #[cfg(any(feature = "tcp", feature = "uds"))]
  pub(crate) accept_multi_off: bool,
  /// Accept entries whose multishot submission still needs an arm entry.
  #[cfg(any(feature = "tcp", feature = "uds"))]
  pub(crate) accept_need_arm_li: Vec<ReadyKey>,
  /// Multishot receive entries owned by the managed pools of this loop.
  #[cfg(feature = "tcp")]
  pub(crate) recv_slab: GenSlab<MultiRecv>,
  /// Receive entries whose multishot submission still needs an arm entry.
  #[cfg(feature = "tcp")]
  pub(crate) recv_need_arm_li: Vec<ReadyKey>,
  /// Whether the kernel rejected the multishot receive form on this loop.
  ///
  /// The rejection describes the kernel, not one connection, so a single
  /// `EINVAL` or `EOPNOTSUPP` retires the form for every managed receive of the
  /// loop and each call falls back to the single-shot entry.
  #[cfg(feature = "tcp")]
  pub(crate) recv_multi_off: bool,
  /// Multishot `recvmsg` entries owned by the managed pools of this loop.
  ///
  /// The provided buffer ring and the waker list it parks on both come from the
  /// managed-pool machinery, which the compile-time feature gate already
  /// carries, so a datagram endpoint joins the same pump shape as a stream.
  #[cfg(all(feature = "udp", feature = "tcp"))]
  pub(crate) recvmsg_slab: GenSlab<MultiRecvMsg>,
  /// `recvmsg` entries whose multishot submission still needs an arm entry.
  #[cfg(all(feature = "udp", feature = "tcp"))]
  pub(crate) recvmsg_need_arm_li: Vec<ReadyKey>,
  /// Whether the kernel rejected the multishot `recvmsg` form on this loop.
  ///
  /// The rejection describes the kernel, not one socket, so a single `EINVAL`,
  /// `EOPNOTSUPP` or old-kernel single-shot signature retires the form for every
  /// datagram socket of the loop and every managed receive falls back to the
  /// single-shot entry.
  #[cfg(all(feature = "udp", feature = "tcp"))]
  pub(crate) recvmsg_multi_off: bool,
  /// Deadline timespecs, their free lists and the tags whose expiry is pending.
  ///
  /// A linked timeout entry names one timespec by address, so the driver owns
  /// every timespec until the kernel reports that entry back; a cancelled future
  /// can then never free memory the kernel still polls. The table is sized once
  /// to the submission depth, so no deadline allocation ever moves an address
  /// the kernel holds.
  pub(crate) link_ts: LinkTs,
  /// Descriptors of abandoned closes whose completion the kernel still owes.
  ///
  /// A close token is a bare descriptor without a destructor, so a future dropped
  /// in flight would leak it whenever the kernel reports a recoverable error and
  /// leaves the descriptor open. The descriptor sits at the slot index beside the
  /// generation that abandoned it, so the completion pass finds it with one
  /// indexed read and a stale completion never takes a newer slot's entry.
  #[cfg(any(feature = "net", feature = "fs"))]
  pub(crate) close_orphan_li: CloseOrphan,
  /// Entries currently waiting in [`DriverInner::close_orphan_li`].
  ///
  /// Kept in lockstep with the indexed table so the table can drop back to
  /// empty once the last close completion lands without scanning it.
  #[cfg(any(feature = "net", feature = "fs"))]
  pub(crate) close_orphan_live_cnt: usize,
  /// NAPI registration currently enabled, if any.
  #[cfg(feature = "net")]
  pub(crate) napi_reg: Option<abi::IoUringNapi>,
}

impl Drop for DriverInner {
  fn drop(&mut self) {
    // A provided buffer ring must leave the kernel before its mapping is
    // unmapped, so every surviving registration is dropped first.
    #[cfg(feature = "tcp")]
    for weak in &self.pbuf_ring_li {
      if let Some(pbuf) = weak.upgrade() {
        pbuf.unregister(&self.ring);
      }
    }
    // The kernel must drop every registered slot before the ring goes away, so
    // the table is unregistered while the descriptor is still alive.
    #[cfg(any(feature = "net", feature = "fs"))]
    self.fixed_fd.unregister(&self.ring);
    // NAPI tracking belongs to this ring, so it leaves the kernel before the
    // descriptor closes instead of lingering in the network stack.
    #[cfg(feature = "net")]
    if let Some(arg) = self.napi_reg.take() {
      let _ = self
        .ring
        .register(IORING_UNREGISTER_NAPI, (&raw const arg).cast::<c_void>(), 1);
    }
    // Fixed buffers are pinned user memory, so the registration leaves the
    // kernel while the ring descriptor is still open instead of relying on the
    // close to release it.
    #[cfg(any(feature = "fs", feature = "tcp", feature = "udp"))]
    if self.fixed_buf_registered {
      let _ = self.ring.unregister_buf_li();
      self.fixed_buf_registered = false;
      self.fixed_buf_range_li.clear();
      self.fixed_buf_overlap = false;
    }
    #[cfg(feature = "signal")]
    {
      // The handler must stop touching this loop's event descriptor before it
      // closes, so every watch is released while the descriptor is still open.
      let mut sig_waker_li = Vec::new();
      self.signal.borrow_mut().shutdown(&mut sig_waker_li);
      // The borrow is gone before any task runs, so a destructor that re-enters
      // the loop finds the cell free. Each parked task is woken instead of merely
      // dropped: a dropped waker leaves the signal waiter parked forever, while a
      // wake makes its next poll observe the released watch.
      for waker in sig_waker_li {
        waker.wake();
      }
    }
    // Wake handles may outlive the loop; a later wake must not touch the
    // descriptor once this loop is gone.
    self.wake.close();
    // Multishot entries and socket closes keep references into `fd_slab`. The
    // handles are drained first so their `SharedFd` drops observe a dead loop
    // (the strong count is already zero) and never try to re-borrow it, and the
    // descriptor table then closes every remaining descriptor exactly once.
    #[cfg(any(feature = "tcp", feature = "uds"))]
    {
      self.accept_slab.reset();
      self.accept_need_arm_li.clear();
    }
    #[cfg(feature = "tcp")]
    {
      self.recv_slab.reset();
      self.recv_need_arm_li.clear();
    }
    #[cfg(all(feature = "udp", feature = "tcp"))]
    {
      self.recvmsg_slab.reset();
      self.recvmsg_need_arm_li.clear();
    }
    #[cfg(feature = "net")]
    self.fd_slab.clear();
  }
}

impl DriverInner {
  /// Reserves one kernel-visible deadline and reports its tag and address.
  ///
  /// The driver owns the timespec until the kernel reports the tag back, so a
  /// future that is dropped or cancelled never frees memory a linked timeout
  /// entry may still read. See [`LinkTs`] for the reuse rule of a tag whose
  /// expiry record is still pending and for the generation that keeps a stale
  /// future away from a reused slot.
  #[inline]
  pub(crate) fn alloc_link_ts(&mut self, dur: Duration) -> (LinkTag, u64) {
    self.link_ts.alloc(dur)
  }

  /// Releases a deadline that never reached the kernel.
  ///
  /// This is the one release without a generation: it runs right after
  /// [`Self::alloc_link_ts`] when the ring rejects the entry, so no other
  /// allocation can have reused the slot in between.
  #[inline]
  pub(crate) fn free_link_ts(&mut self, tag: u64) {
    self.link_ts.release_unarmed(tag);
  }

  /// Takes the expiry record of the reservation named by `tag` and `gen`,
  /// reporting whether the deadline fired.
  #[inline]
  pub(crate) fn take_link_fired(&mut self, tag: u64, gen_no: u64) -> bool {
    self.link_ts.take_fired(tag, gen_no)
  }

  /// Records the descriptor of an abandoned close for the completion pass.
  ///
  /// A build without a socket or file layer has no close operation, so the call
  /// reduces to a no-op there.
  #[inline]
  pub(crate) fn watch_close_orphan(&mut self, key: SlotKey, fd: RawFd) {
    #[cfg(any(feature = "net", feature = "fs"))]
    super::reap::track_close_orphan(
      &mut self.close_orphan_li,
      &mut self.close_orphan_live_cnt,
      key,
      fd,
    );
    #[cfg(not(any(feature = "net", feature = "fs")))]
    let _ = (key, fd);
  }

  /// Whether any multishot receive entry is still armed in the kernel.
  ///
  /// Teardown keeps draining while one is armed, because the kernel still owns
  /// the provided blocks that entry selected.
  pub(crate) fn has_armed_recv(&self) -> bool {
    #[cfg(feature = "tcp")]
    {
      #[cfg(feature = "udp")]
      {
        self.recv_slab.iter().any(|(_, entry)| entry.is_armed())
          || self.recvmsg_slab.iter().any(|(_, entry)| entry.is_armed())
      }
      #[cfg(not(feature = "udp"))]
      {
        self.recv_slab.iter().any(|(_, entry)| entry.is_armed())
      }
    }
    #[cfg(not(feature = "tcp"))]
    false
  }

  /// Releases fixed slot `idx` immediately if no SQEs remain unconsumed, or defers it.
  #[cfg(any(feature = "net", feature = "fs"))]
  pub(crate) fn release_or_defer_fixed_slot(&mut self, idx: u32) {
    if self.ring.sq_unflushed() == 0 && self.ring.sq_pending() == 0 {
      self.fixed_fd.release(&self.ring, idx);
    } else {
      self.release_fd_li.push(idx);
    }
  }

  /// Releases the fixed slot and every multishot entry bound to `slot`.
  ///
  /// The synchronous detach and the deferred release both funnel through this
  /// single transition, so a newly added multishot slab only has to be handled
  /// here. The returned wakers must be woken by the caller after it drops its
  /// driver borrow, because a wake may re-enter the driver.
  #[cfg(feature = "net")]
  pub(crate) fn release_handle_state(
    &mut self,
    slot: u32,
    fixed_idx: u32,
    drop_multi: bool,
  ) -> Vec<Waker> {
    if fixed_idx != NO_FIXED_IDX {
      self.release_or_defer_fixed_slot(fixed_idx);
    }
    if !drop_multi || slot == NO_FD_SLOT {
      return Vec::new();
    }
    self.drop_multi_slabs(slot)
  }

  /// Retires every multishot entry bound to `slot` and collects its wakers.
  ///
  /// `drop_entry` misses in constant time when `slot` owns no entry of a pump,
  /// so the slabs need no emptiness pre-check.
  #[cfg(all(feature = "net", any(feature = "tcp", feature = "uds")))]
  pub(crate) fn drop_multi_slabs(&mut self, slot: u32) -> Vec<Waker> {
    let out = self.drop_multi_accept(slot);
    #[cfg(feature = "tcp")]
    let mut out = out;
    #[cfg(feature = "tcp")]
    out.extend(self.drop_multi_recv(slot));
    #[cfg(all(feature = "tcp", feature = "udp"))]
    out.extend(self.drop_multi_recvmsg(slot));
    out
  }

  /// No multishot pump is compiled in, so no entry can be bound to `slot`.
  #[cfg(all(feature = "net", not(any(feature = "tcp", feature = "uds"))))]
  #[inline]
  pub(crate) fn drop_multi_slabs(&mut self, _slot: u32) -> Vec<Waker> {
    Vec::new()
  }

  /// Releases deferred fixed slots once the SQ has no unflushed/pending entries.
  #[cfg(any(feature = "net", feature = "fs"))]
  pub(crate) fn drain_release_fd_li(&mut self) {
    if !self.release_fd_li.is_empty()
      && self.ring.sq_unflushed() == 0
      && self.ring.sq_pending_live() == 0
    {
      // The batch keeps the vector's capacity and merges contiguous indices
      // into one kernel update, so a burst of closed connections neither
      // reallocates nor issues one syscall per slot.
      self
        .fixed_fd
        .release_batch(&self.ring, &mut self.release_fd_li);
    }
  }

  /// No-op when fixed descriptor tables are compiled out.
  #[cfg(not(any(feature = "net", feature = "fs")))]
  #[inline]
  pub(crate) fn drain_release_fd_li(&mut self) {}

  /// Parks one owner token beside the slot index it belongs to.
  ///
  /// The index is the slot key itself, so releasing the slot later is a direct
  /// take instead of a scan of every deferred token.
  pub(crate) fn defer_raw(&mut self, key: SlotKey, raw: Box<dyn Any>) {
    let idx = key.idx as usize;
    if self.deferred_raw_li.len() <= idx {
      self.deferred_raw_li.resize_with(idx + 1, || None);
    }
    // A slot carries at most one token: the single drop that abandons the slot
    // parks it here, and the completion that reclaims the slot releases it. A
    // displaced token would be dropped while the kernel still reads it, so a
    // second defer is a driver bug and must never be papered over in release
    // builds.
    assert!(
      self.deferred_raw_li[idx].replace(raw).is_none(),
      "a slot must not defer two tokens"
    );
    self.deferred_live_cnt += 1;
  }

  /// Releases retained `OP_MSG_RING` targets once every published SQE has been
  /// consumed by the kernel.
  #[inline]
  pub(crate) fn reclaim_msg_targets(&mut self) {
    if !self.pending_msg_target_li.is_empty()
      && self.ring.sq_unflushed() == 0
      && self.ring.sq_pending_live() == 0
    {
      self.pending_msg_target_li.clear();
    }
  }

  /// Commits queued submissions while the kernel still reads the slot overlay.
  ///
  /// The kernel reads the deadline or token out of the slot context when it
  /// accepts the entry, so the overlay must reach the ring before the caller
  /// abandons the slot. A bounded retry absorbs an interrupted enter without
  /// spinning.
  pub(crate) fn flush_sq_before_abandon(&mut self) {
    if self.ring.sq_unflushed() == 0 && self.ring.sq_pending() == 0 {
      return;
    }
    for _ in 0..ABANDON_FLUSH_TRY_MAX {
      match self.ring.submit_and_wait(0, Some(Duration::ZERO)) {
        Ok(0) => break,
        Ok(_) if self.ring.sq_pending() == 0 => break,
        Ok(_) => {}
        Err(err) if interrupted(&err) => {}
        Err(_) => break,
      }
    }
  }
}

#[cfg(feature = "net")]
impl DriverInner {
  /// Stores `fd` as a live entry and returns the slot the handle carries.
  #[inline]
  pub(crate) fn alloc_fd(&mut self, fd: OwnedFd) -> u32 {
    self.fd_slab.insert(FdEntry {
      fd,
      ref_cnt: 1,
      #[cfg(any(feature = "tcp", feature = "uds"))]
      multi_udata: 0,
    })
  }

  /// Multishot completion identifier bound to `slot`, or zero when none.
  #[cfg(any(feature = "tcp", feature = "uds"))]
  #[inline]
  pub(crate) fn fd_multi(&self, slot: u32) -> u64 {
    self.fd_slab.get(slot).map_or(0, |entry| entry.multi_udata)
  }

  /// Rebinds the multishot completion identifier of `slot`.
  #[cfg(any(feature = "tcp", feature = "uds"))]
  #[inline]
  pub(crate) fn set_fd_multi(&mut self, slot: u32, udata: u64) {
    if let Some(entry) = self.fd_slab.get_mut(slot) {
      entry.multi_udata = udata;
    }
  }

  /// Adds one operation token reference to `slot`.
  #[inline]
  pub(crate) fn retain_fd(&mut self, slot: u32) {
    retain_fd_slot(&mut self.fd_slab, slot);
  }

  /// Drops one reference to `slot`, returning the descriptor when the last one
  /// leaves so the caller can close it outside the driver borrow.
  #[inline]
  pub(crate) fn release_fd(&mut self, slot: u32) -> Option<OwnedFd> {
    release_fd_slot(&mut self.fd_slab, slot)
  }

  /// Takes the descriptor when the handle is its only live reference.
  ///
  /// An in-flight request or an armed multishot entry keeps a reference of its
  /// own, so the handle cannot yield the descriptor while either is live. The
  /// check and the removal happen under one borrow, which lets a caller reject
  /// the detach before touching any handle field.
  #[inline]
  pub(crate) fn take_detachable_fd(&mut self, slot: u32) -> Option<OwnedFd> {
    let entry = self.fd_slab.get(slot)?;
    if entry.ref_cnt != 1 {
      return None;
    }
    self.fd_slab.remove(slot).map(|entry| entry.fd)
  }

  /// Current reference count of `slot`, or `0` if closed/removed.
  #[cfg(feature = "net")]
  #[inline]
  pub(crate) fn fd_ref_cnt(&self, slot: u32) -> u32 {
    self.fd_slab.get(slot).map_or(0, |entry| entry.ref_cnt)
  }

  /// Registers or updates the async waiter waiting for `slot` to reach `ref_cnt <= 1`.
  ///
  /// Returns any replaced waker so the caller drops it outside the `RefCell` borrow.
  #[cfg(feature = "net")]
  pub(crate) fn register_detach_wait(&mut self, slot: u32, waker: &Waker) -> Option<Waker> {
    if let Some((_, existing)) = self.detach_wait_li.iter_mut().find(|(s, _)| *s == slot) {
      if !existing.will_wake(waker) {
        return Some(replace(existing, waker.clone()));
      }
    } else {
      self.detach_wait_li.push((slot, waker.clone()));
    }
    None
  }

  /// Removes any async settle-detach waiter for `slot`, returning it so the
  /// caller drops it outside the `RefCell` borrow.
  #[cfg(feature = "net")]
  pub(crate) fn remove_detach_wait(&mut self, slot: u32) -> Option<Waker> {
    let idx = self.detach_wait_li.iter().position(|(s, _)| *s == slot)?;
    Some(self.detach_wait_li.swap_remove(idx).1)
  }

  /// Extracts detach waiters matching `slot` once `slot` is ready or closed (`ref_cnt <= 1`).
  #[cfg(feature = "net")]
  pub(crate) fn take_detach_wakers(&mut self, slot: u32, out: &mut Vec<Waker>) {
    if self.detach_wait_li.is_empty() || self.fd_ref_cnt(slot) > 1 {
      return;
    }
    let mut i = 0;
    while i < self.detach_wait_li.len() {
      if self.detach_wait_li[i].0 == slot {
        out.push(self.detach_wait_li.swap_remove(i).1);
      } else {
        i += 1;
      }
    }
  }

  /// Drains detach waiters whose descriptors are released or whose multishot
  /// receive already settled.
  ///
  /// A socket whose `MultiRecv` still holds its descriptor reference cannot be
  /// detached, but a waiter that observes a disarmed entry, unread payload or
  /// EOF must wake even while `ref_cnt > 1`: the poll then either returns the
  /// preserved payload or drops the quiet entry.
  #[cfg(feature = "net")]
  pub(crate) fn drain_ready_detach_wakers(&mut self, out: &mut Vec<Waker>) {
    if self.detach_wait_li.is_empty() {
      return;
    }
    let mut i = 0;
    while i < self.detach_wait_li.len() {
      let slot = self.detach_wait_li[i].0;
      let released = self.fd_slab.get(slot).is_none_or(|e| e.ref_cnt <= 1);
      #[cfg(feature = "tcp")]
      let multi_settled = self.multi_recv_settled(slot);
      #[cfg(not(feature = "tcp"))]
      let multi_settled = false;
      if released || multi_settled {
        out.push(self.detach_wait_li.swap_remove(i).1);
      } else {
        i += 1;
      }
    }
  }
}

/// Adds one reference to `slot` in `fd_slab`.
#[cfg(feature = "net")]
#[inline]
fn retain_fd_slot(fd_slab: &mut Slab<FdEntry>, slot: u32) {
  if let Some(entry) = fd_slab.get_mut(slot) {
    entry.ref_cnt += 1;
  }
}

/// Drops one reference to `slot` and returns the descriptor when it was the
/// last one.
#[cfg(feature = "net")]
pub(crate) fn release_fd_slot(fd_slab: &mut Slab<FdEntry>, slot: u32) -> Option<OwnedFd> {
  {
    let entry = fd_slab.get_mut(slot)?;
    if entry.ref_cnt > 1 {
      entry.ref_cnt -= 1;
      return None;
    }
  }
  fd_slab.remove(slot).map(|entry| entry.fd)
}
