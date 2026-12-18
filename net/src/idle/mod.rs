//! Generic three-tier per-core idle connection dehydration pool.
//!
//! Tier 0 (active) sessions dehydrate at clean protocol boundaries into Tier 1
//! (`IdleSlot<S>` stored inline inside [`IdleTcpSet`]). A hierarchical deadline
//! wheel enforces `idle_session_timeout` and promotes long-idle overlays into
//! Tier 2A, while an aborted token wakes the driver for cancellation. Cold
//! overlays are packed into a few shared multi-mebibyte page-arena blocks: one
//! VMA per block instead of one per connection, so a million parked connections
//! stay far below `vm.max_map_count`. The reclaim hook is armed only while slab
//! pages or arena blocks can actually be released, so an empty or steady-state
//! core never wakes for a periodic tick.

mod arena;
mod outcome;
mod reclaim;
mod slot;
mod table;
mod wheel;

use core::{
  mem::{replace, take},
  time::Duration,
};
use std::{rc::Rc, time::Instant};

use anydb_engine_spi::{IdleParkReq, IdleSessionSpi, IdleTls, ResumedConn};
use hio::{
  ErrorKind, ReclaimId,
  idle::{IdleEvent, IdleKey, IdleTcpSet, idle_set_with},
  slab::SlabKey,
  sync::{AbortSource, AbortToken, mpsc},
  time::timeout_at,
  try_register_reclaim, unregister_reclaim,
};
pub use outcome::{IdleResume, IdleSweep, IdleTake};
pub use slot::{IDLE_SLOT_META_BYTE, IdleSlot};
pub use table::IdleSlotHandle;

use self::{
  arena::{DeepArena, DeepOverlay},
  reclaim::ReclaimTick,
  slot::{IdleOverlayState, deadline_after, swap_remove_slot},
  wheel::{NO_NODE, TimerWheel},
};
use crate::error::{Error, Result};

/// Result of awaiting [`IdleConnPool::next_event_into`] or [`IdleConnPool::next_event`].
pub enum IdleWake {
  /// `n` ready events were written into the caller buffer.
  Ready(usize),
  /// The coarse sweep interval elapsed.
  Sweep,
}

impl<S: IdleSessionSpi> Drop for IdleConnPool<S> {
  fn drop(&mut self) {
    if let Some(id) = self.reclaim_id.take() {
      let _ = unregister_reclaim(id);
    }
  }
}

/// Protocol-agnostic per-core three-tier idle connection pool.
pub struct IdleConnPool<S: IdleSessionSpi> {
  /// Parked sockets keyed to their slot in the shared slot table.
  set: IdleTcpSet<SlabKey>,
  /// Shared parked-slot table reachable by cancellation and activity reads.
  slots: IdleSlotHandle<S>,
  /// Live keys in `set`, enabling linear coarse sweeps and O(1) swap-remove.
  key_li: Vec<IdleKey>,
  /// Reusable scratch event buffer for [`IdleTcpSet::wait_ready`].
  event_li: Vec<IdleEvent>,
  /// Shared Tier 2A overlay arena.
  arena: DeepArena,
  /// Hierarchical deadline wheel replaced the fixed coarse sweep.
  wheel: TimerWheel,
  /// Scratch list of keys whose wheel deadline fired.
  due_li: Vec<IdleKey>,
  /// Scratch list of aborted keys found by a full scan.
  abort_li: Vec<IdleKey>,
  /// Monotonic timestamp of the last full abort scan, absent before the first.
  last_abort_scan_ms: Option<u64>,
  /// Coarse sweep interval, used as the ceiling between full abort scans.
  sweep: Duration,
  /// Monotonic instant of the pool creation, the base of every parked deadline.
  start: Instant,
  /// Reclaim flag shared with the executor tick.
  reclaim: Rc<ReclaimTick>,
  /// Registered reclaim hook handle, absent outside an executor context.
  reclaim_id: Option<ReclaimId>,
}

impl<S: IdleSessionSpi> IdleConnPool<S> {
  /// Creates an empty idle connection pool on the calling core.
  ///
  /// # Errors
  ///
  /// Returns the driver failure of the underlying idle set.
  pub fn new(sweep: Duration, batch: usize) -> Result<Self> {
    let (wake, _rx) = mpsc::channel(1);
    Self::new_with_wake(sweep, batch, wake)
  }

  /// Creates an empty idle pool whose reclaim tick also wakes the driver.
  ///
  /// A driver loop that awaits the paired receiver keeps reaping slab pages
  /// even after the last parked connection disappeared.
  ///
  /// # Errors
  ///
  /// Returns the driver failure of the underlying idle set.
  pub(crate) fn new_with_wake(
    sweep: Duration,
    batch: usize,
    wake: mpsc::Sender<()>,
  ) -> Result<Self> {
    let set = idle_set_with()?;
    let reclaim = Rc::new(ReclaimTick::new(wake));
    let start = Instant::now();
    Ok(Self {
      set,
      slots: IdleSlotHandle::default(),
      key_li: Vec::new(),
      event_li: vec![
        IdleEvent {
          key: IdleKey::from_u64(0),
          hup: false,
        };
        batch.max(1)
      ],
      arena: DeepArena::new(),
      wheel: TimerWheel::new(),
      due_li: Vec::new(),
      abort_li: Vec::new(),
      last_abort_scan_ms: None,
      sweep,
      start,
      reclaim,
      // An empty pool owns no page to reclaim, so the 1 Hz hook is armed on
      // the first park and unloaded again after the final reclaim pass.
      reclaim_id: None,
    })
  }

  /// Current monotonic millisecond timestamp of this pool.
  #[inline]
  pub(crate) fn now_ms(&self) -> u64 {
    u64::try_from(self.start.elapsed().as_millis()).unwrap_or(u64::MAX)
  }

  /// Coarse sweep interval expressed in monotonic milliseconds.
  #[inline]
  fn sweep_ms(&self) -> u64 {
    u64::try_from(self.sweep.as_millis()).unwrap_or(u64::MAX)
  }

  /// Dehydrates `req.session` and parks `req.io` inside [`IdleTcpSet`].
  ///
  /// # Errors
  ///
  /// Returns [`Error::IdleWouldBlock`] when parked userspace TLS still buffers
  /// unread bytes, or a driver error when the socket cannot join the idle set.
  pub fn park(&mut self, id: u64, req: IdleParkReq<S>) -> Result<()> {
    self.park_keyed(id, req).map(|_key| ())
  }

  /// Parks one connection only after its transport is provably detachable.
  ///
  /// The driver retires a cancelled readiness wait at its own fence, so this
  /// await settles in place instead of probing the descriptor and sleeping
  /// between attempts.
  ///
  /// # Errors
  ///
  /// Returns [`Error::IdleWouldBlock`] when parked userspace TLS still buffers
  /// unread bytes or the socket cannot detach, and a driver error when the
  /// socket cannot join the idle set.
  pub async fn park_settled(&mut self, id: u64, req: IdleParkReq<S>) -> Result<()> {
    self.park_settled_keyed(id, req).await.map(|_key| ())
  }

  /// Parks one connection and returns the key that addresses it.
  ///
  /// The slot is built before the transport joins the set, so a rejected park
  /// leaves no half-filled entry behind.
  ///
  /// # Errors
  ///
  /// Same conditions as [`Self::park_settled`].
  pub async fn park_settled_keyed(&mut self, id: u64, req: IdleParkReq<S>) -> Result<IdleKey> {
    if req.tls.has_buffered_read() {
      return Err(Error::IdleWouldBlock);
    }
    let slot = self.make_slot(id, req.session, req.tls, req.abort, req.deep_delay_ms);
    let slot_key = self.slots.insert(slot);
    let key = match self.set.park_settled_with(req.io, slot_key).await {
      Ok(key) => key,
      Err((_stream, failed, err)) if err.kind() == ErrorKind::WouldBlock => {
        self.slots.remove(failed);
        return Err(Error::IdleWouldBlock);
      }
      Err((_stream, failed, err)) => {
        self.slots.remove(failed);
        return Err(Error::from(err));
      }
    };
    self.slots.bind_key(slot_key, key);
    self.key_li.push(key);
    self.mark_reclaim_dirty();
    self.reschedule_key(key);
    Ok(key)
  }

  fn make_slot(
    &self,
    id: u64,
    mut session: S,
    tls: IdleTls,
    abort: AbortToken,
    deep_delay_ms: u64,
  ) -> IdleSlot<S> {
    let now_ms = self.now_ms();
    let idle_deadline_ms = deadline_after(now_ms, session.idle_timeout_ms());
    let overlay = session
      .dehydrate_overlay()
      .map_or(IdleOverlayState::None, IdleOverlayState::Hot);
    IdleSlot {
      slot_idx: u32::try_from(self.key_li.len()).unwrap_or(u32::MAX),
      id,
      key: IdleKey::from_u64(0),
      session,
      tls,
      abort: false,
      abort_token: abort,
      overlay,
      idle_deadline_ms,
      deep_at_ms: deadline_after(now_ms, deep_delay_ms),
      wheel_pos: NO_NODE,
    }
  }

  /// Dehydrates `req.session`, parks `req.io`, and returns the assigned key.
  ///
  /// The key addresses the parked connection for the inline fast path
  /// ([`Self::try_recv`], [`Self::try_send`], [`Self::rearm`]).
  ///
  /// # Errors
  ///
  /// Same conditions as [`Self::park`].
  pub fn park_keyed(&mut self, id: u64, req: IdleParkReq<S>) -> Result<IdleKey> {
    if req.tls.has_buffered_read() {
      return Err(Error::IdleWouldBlock);
    }
    let slot = self.make_slot(id, req.session, req.tls, req.abort, req.deep_delay_ms);
    let slot_key = self.slots.insert(slot);
    let key = self
      .set
      .park_with(req.io, slot_key)
      .map_err(|(_stream, failed, err)| {
        self.slots.remove(failed);
        Error::from(err)
      })?;
    self.slots.bind_key(slot_key, key);
    self.key_li.push(key);
    self.mark_reclaim_dirty();
    self.reschedule_key(key);
    Ok(key)
  }

  /// Non-blocking receive directly on a parked connection without unparking.
  ///
  /// # Errors
  ///
  /// Returns a `WouldBlock` I/O failure when no bytes are queued, or a socket
  /// failure.
  pub fn try_recv(&mut self, key: IdleKey, buf: &mut [u8]) -> Result<usize> {
    self.set.try_recv(key, buf).map_err(Error::from)
  }

  /// Non-blocking send directly on a parked connection without unparking.
  ///
  /// # Errors
  ///
  /// Returns a `WouldBlock` I/O failure when the send buffer is full, or a
  /// socket failure.
  pub fn try_send(&mut self, key: IdleKey, buf: &[u8]) -> Result<usize> {
    self.set.try_send(key, buf).map_err(Error::from)
  }

  /// Re-arms one-shot readiness on `key` after draining inline I/O.
  ///
  /// # Errors
  ///
  /// Reports closed keys or backend registration failures.
  pub fn rearm(&mut self, key: IdleKey) -> Result<()> {
    self.set.rearm(key).map_err(Error::from)?;
    self.reschedule_key(key);
    Ok(())
  }

  /// Re-arms one-shot readiness on every key of a served readiness batch.
  ///
  /// The driver continues past individual failures and reports the first one,
  /// so a batch with a stale key still re-arms the healthy remainder.
  ///
  /// # Errors
  ///
  /// Reports the first closed key or backend registration failure.
  pub fn rearm_batch(&mut self, key_li: &[IdleKey]) -> Result<()> {
    let res = self.set.rearm_batch(key_li).map_err(Error::from);
    for &key in key_li {
      self.reschedule_key(key);
    }
    res
  }

  /// Arms the 1 Hz reclaim hook when slab pages or arena blocks can be freed.
  ///
  /// A park, resume, close or deep-sleep that leaves every slab page live and
  /// every arena block dense has nothing for the tick to release, so the hook
  /// stays unloaded and `hio_exec::ReclaimHookList::next_reclaim_ns()` stays at
  /// `None` instead of waking a steady-state core once per second.
  fn mark_reclaim_dirty(&mut self) {
    if !self.set.has_reclaimable() && !self.arena.has_garbage() && !self.slots.has_reclaimable() {
      return;
    }
    self.reclaim.mark();
    if self.reclaim_id.is_none() {
      let hook = Rc::clone(&self.reclaim);
      // Without a current executor the hook cannot be armed; the pool still
      // reclaims on its own sweep, so this is not an error.
      self.reclaim_id = try_register_reclaim(hook).ok();
    }
  }

  /// Unloads the 1 Hz hook once nothing more can be released.
  ///
  /// A parked-only core whose slab pages are all live and whose arena owns no
  /// sparse block has no work for the tick, so the hook is dropped and the
  /// executor sleeps until the next park, resume, or close re-arms it.
  fn settle_reclaim(&mut self) {
    if self.set.has_reclaimable() || self.arena.has_garbage() || self.slots.has_reclaimable() {
      return;
    }
    self.reclaim.settle();
    if let Some(id) = self.reclaim_id.take() {
      let _ = unregister_reclaim(id);
    }
  }

  /// Whether a reclaim pass is pending for this pool.
  ///
  /// A pool whose slab pages are all live and whose arena owns no sparse block
  /// reports `false`, which is what lets the executor sleep without a tick.
  #[inline]
  pub fn reclaim_pending(&self) -> bool {
    self.reclaim.pending()
  }

  /// Armed timing-wheel nodes and the node storage capacity.
  ///
  /// The pair backs the retention regression test that a drained wheel releases
  /// its high-water node allocation instead of keeping it for the pool's life.
  #[doc(hidden)]
  #[inline]
  pub fn wheel_node_stat(&self) -> (usize, usize) {
    self.wheel.node_stat()
  }

  /// Arms one wheel node for `key` at its earliest live deadline.
  fn reschedule_key(&mut self, key: IdleKey) {
    let Some((deadline, old_pos)) =
      self.with_slot(key, |slot| (slot.wheel_deadline(), slot.wheel_pos))
    else {
      return;
    };
    if old_pos != NO_NODE {
      self.wheel.remove(old_pos);
    }
    let pos = if deadline == 0 {
      NO_NODE
    } else {
      self.wheel.insert(key, deadline, self.now_ms())
    };
    self.with_slot_mut(key, |slot| slot.wheel_pos = pos);
  }

  /// Removes the wheel node of `key` before the slot disappears.
  fn unschedule_key(&mut self, key: IdleKey) {
    let Some(pos) = self.with_slot(key, |slot| slot.wheel_pos) else {
      return;
    };
    if pos == NO_NODE {
      return;
    }
    self.wheel.remove(pos);
    self.with_slot_mut(key, |slot| slot.wheel_pos = NO_NODE);
  }

  /// Releases one cold overlay and rewrites the handle of the entry that
  /// moved into its position.
  fn release_deep(&mut self, deep: &DeepOverlay) {
    let Some((key, pos)) = self.arena.release(deep) else {
      return;
    };
    self.with_slot_mut(key, |slot| {
      if let IdleOverlayState::Deep(deep) = &mut slot.overlay {
        deep.pos = pos as u32;
      }
    });
  }

  /// Consumes the 1 Hz reclaim tick and releases idle slab pages when due.
  ///
  /// Returns whether the tick was due and the reclamation pass ran.
  pub fn reclaim_tick(&mut self) -> bool {
    if !self.reclaim.take_due() {
      return false;
    }
    self.reclaim_idle();
    true
  }

  /// Consumes an elapsed timing-wheel boundary and reports whether any idle
  /// connection needs scanning.
  #[inline]
  pub(crate) fn take_sweep_due(&mut self) -> bool {
    !self.is_empty() && self.wheel.has_due(self.now_ms())
  }

  /// Waits for socket readiness or the next armed deadline without allocating.
  ///
  /// A pool with an armed wheel blocks until that boundary; a pool whose
  /// parked connections carry no deadline blocks on readiness alone, so an
  /// idle core sleeps without a periodic tick. An empty pool waits on readiness
  /// alone, so a core that parked nothing never wakes for a sweep it has
  /// nothing to scan.
  ///
  /// # Errors
  ///
  /// Returns the driver failure of the readiness wait.
  pub(crate) async fn next_event_into(
    set: &mut IdleTcpSet<SlabKey>,
    deadline: Option<Instant>,
    out: &mut Vec<IdleEvent>,
  ) -> Result<IdleWake> {
    match deadline {
      None => Ok(IdleWake::Ready(set.wait_ready(out.as_mut_slice()).await?)),
      Some(deadline) => match timeout_at(deadline, set.wait_ready(out.as_mut_slice())).await {
        Ok(Ok(cnt)) => Ok(IdleWake::Ready(cnt)),
        Ok(Err(err)) => Err(Error::from(err)),
        Err(_) => Ok(IdleWake::Sweep),
      },
    }
  }

  /// Waits for socket readiness or the next armed deadline.
  ///
  /// Convenience wrapper over [`Self::next_event_into`] that keeps the events
  /// in the pool buffer; call [`Self::event_slice`] to observe them.
  ///
  /// # Errors
  ///
  /// Returns the driver failure of the readiness wait.
  pub async fn next_event(&mut self) -> Result<IdleWake> {
    // An empty pool owns no deadline, so it parks on readiness instead of
    // reporting a periodic sweep that would scan nothing.
    let deadline = self
      .wheel
      .next_boundary_ms()
      .map(|ms| self.start + Duration::from_millis(ms));
    Self::next_event_into(&mut self.set, deadline, &mut self.event_li).await
  }

  /// Ready events written by the last [`Self::next_event`] call.
  #[inline]
  pub fn event_slice(&self, cnt: usize) -> &[IdleEvent] {
    &self.event_li[..cnt.min(self.event_li.len())]
  }

  /// Unparks and rehydrates one connection from a readiness event.
  pub fn resume_event(&mut self, event: IdleEvent) -> IdleResume<S> {
    self.resume_key(event.key, event.hup)
  }

  /// Packs one Tier 1 overlay into the shared cold arena in place.
  fn deep_sleep_key(&mut self, key: IdleKey) -> Result<()> {
    let Some(Some(overlay)) = self.with_slot_mut(key, |slot| {
      match replace(&mut slot.overlay, IdleOverlayState::None) {
        IdleOverlayState::Hot(overlay) => Some(overlay),
        state @ (IdleOverlayState::None | IdleOverlayState::Deep(_)) => {
          slot.overlay = state;
          None
        }
      }
    }) else {
      return Ok(());
    };
    match self.arena.store(key, &overlay, self.now_ms()) {
      Ok(deep) => {
        self.with_slot_mut(key, |slot| slot.overlay = IdleOverlayState::Deep(deep));
        self.mark_reclaim_dirty();
        Ok(())
      }
      Err(err) => {
        self.with_slot_mut(key, |slot| slot.overlay = IdleOverlayState::Hot(overlay));
        Err(err)
      }
    }
  }

  /// Resolves aborted connections and every timing-wheel deadline that elapsed.
  ///
  /// Aborts are checked first so a cancelled connection is resumed rather than
  /// reported as expired. The full abort scan is what a cancel wake arrives
  /// for; while the wheel keeps firing, the scan still runs once per coarse
  /// sweep interval so a cancellation cannot be starved by expiries.
  pub fn sweep(&mut self) -> IdleSweep<S> {
    let now_ms = self.now_ms();
    let mut out = IdleSweep::default();
    if self.key_li.is_empty() {
      return out;
    }
    let aborted = self.slots.take_aborted_key();
    if !aborted.is_empty() {
      out.resumed_li.reserve(aborted.len());
      for key in aborted {
        out.absorb(self.resume_key(key, false));
      }
    }
    let scan_abort = !self.wheel.has_due(now_ms)
      || self
        .last_abort_scan_ms
        .is_none_or(|last| now_ms.saturating_sub(last) >= self.sweep_ms());
    if scan_abort {
      self.last_abort_scan_ms = Some(now_ms);
      self.abort_li.clear();
      for &key in &self.key_li {
        if self
          .with_slot(key, |slot| slot.abort_token.is_aborted())
          .unwrap_or(false)
        {
          self.abort_li.push(key);
        }
      }
      let abort_li = take(&mut self.abort_li);
      out.resumed_li.reserve(abort_li.len());
      for key in abort_li {
        out.absorb(self.resume_key(key, false));
      }
    }
    let mut due_li = take(&mut self.due_li);
    due_li.clear();
    self.wheel.drain(now_ms, &mut due_li);
    // The wheel released these nodes; clear the cached positions before any
    // later removal looks at them.
    for &key in &due_li {
      self.with_slot_mut(key, |slot| slot.wheel_pos = NO_NODE);
    }
    out.expired_li.reserve(due_li.len());
    for key in due_li.drain(..) {
      self.resolve_due(key, now_ms, &mut out);
    }
    self.due_li = due_li;
    out
  }

  /// Applies one elapsed timing-wheel deadline to its parked connection.
  fn resolve_due(&mut self, key: IdleKey, now_ms: u64, out: &mut IdleSweep<S>) {
    let Some((idle_due, deep_due)) = self.with_slot(key, |slot| {
      let idle_due = slot.idle_deadline_ms != 0 && slot.idle_deadline_ms <= now_ms;
      let deep_due = matches!(&slot.overlay, IdleOverlayState::Hot(_))
        && slot.deep_at_ms != 0
        && slot.deep_at_ms <= now_ms;
      (idle_due, deep_due)
    }) else {
      return;
    };
    if idle_due {
      out.absorb_expired(self.resume_key(key, false));
      return;
    }
    if deep_due
      && let Err(err) = self.deep_sleep_key(key)
      && out.first_err.is_none()
    {
      out.first_err = Some(err);
    }
    self.reschedule_key(key);
  }

  /// Unparks and rehydrates at most `max_cnt` parked connections for shutdown.
  ///
  /// Batching keeps each await bounded, so a core with a million parked
  /// connections still observes the drain deadline between batches.
  pub(crate) fn drain_batch(&mut self, max_cnt: usize) -> IdleSweep<S> {
    let batch = max_cnt.min(self.key_li.len());
    let mut out = IdleSweep {
      resumed_li: Vec::with_capacity(batch),
      ..IdleSweep::default()
    };
    for _ in 0..batch {
      let Some(&key) = self.key_li.last() else {
        break;
      };
      let before = self.key_li.len();
      out.absorb(self.resume_key(key, false));
      if self.key_li.len() == before {
        // A stale key has no slot left; drop it so the loop always advances.
        self.key_li.pop();
      }
    }
    out
  }

  /// Closes every remaining parked socket without re-adopting it into the
  /// reactor.
  ///
  /// Returns the connection identifiers whose protocol state must still be
  /// released. This runs after the shutdown deadline expired, so a peer that
  /// never reads its diagnostic cannot pin the core. Every overlay belongs to a
  /// slot, so once the batch closed the whole set the shared arena has no live
  /// payload left and releases all of its mappings at once.
  pub(crate) fn close_remaining(&mut self) -> Vec<u64> {
    let key_li = take(&mut self.key_li);
    for &key in &key_li {
      self.unschedule_key(key);
    }
    let mut id_li = Vec::with_capacity(key_li.len());
    let slots = self.slots.clone();
    self.set.close_batch_with(&key_li, |slot_key| {
      if let Some(slot) = slots.remove(slot_key) {
        id_li.push(slot.id());
      }
    });
    self.slots.clear();
    self.arena.clear();
    self.mark_reclaim_dirty();
    id_li
  }

  /// Number of currently parked connections.
  #[inline]
  pub fn len(&self) -> usize {
    self.key_li.len()
  }

  /// Whether no connection is parked.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.key_li.is_empty()
  }

  /// Number of allocated slot metadata pages.
  #[must_use]
  pub fn slot_page_cnt(&self) -> usize {
    self.slots.page_cnt()
  }

  /// Releases empty slab and wake pages after a burst of disconnections.
  ///
  /// The final pass also unloads the 1 Hz hook, so a core whose last connection
  /// just disappeared stops waking once per second.
  pub fn reclaim_idle(&mut self) -> usize {
    let now_ms = self.now_ms();
    let freed = self.set.reclaim_idle() + self.slots.reclaim_idle(now_ms.saturating_mul(1_000_000));
    let moved = self.arena.reclaim(now_ms);
    for (key, deep) in moved {
      self.with_slot_mut(key, |slot| {
        if matches!(slot.overlay, IdleOverlayState::Deep(_)) {
          slot.overlay = IdleOverlayState::Deep(deep);
        }
      });
    }
    let live = self.key_li.len();
    if live == 0 {
      self.key_li = Vec::new();
    } else if self.key_li.capacity() > live.saturating_mul(2) {
      self.key_li.shrink_to(live);
    }
    self.settle_reclaim();
    freed
  }

  /// Closes one parked connection without re-adopting it into the reactor.
  ///
  /// Returns the connection identifier that was released.
  pub(crate) fn close_key(&mut self, key: IdleKey) -> Option<u64> {
    let slot_key = *self.set.get(key)?;
    let (id, slot_idx) = self.with_slot(key, |slot| (slot.id(), slot.slot_idx))?;
    self.remove_slot(slot_idx);
    self.unschedule_key(key);
    let _ = self.set.close(key);
    let slot = self.slots.remove(slot_key)?;
    if let IdleOverlayState::Deep(deep) = &slot.overlay {
      self.release_deep(deep);
    }
    self.mark_reclaim_dirty();
    Some(id)
  }

  /// Removes `slot_idx` from `key_li` and updates the swapped tail's `slot_idx`.
  fn remove_slot(&mut self, slot_idx: u32) {
    if let Some(moved) = swap_remove_slot(&mut self.key_li, slot_idx as usize) {
      self.with_slot_mut(moved, |slot| slot.slot_idx = slot_idx);
    }
  }

  /// Unparks one connection and restores its dehydrated overlay, if any.
  fn resume_key(&mut self, key: IdleKey, hup: bool) -> IdleResume<S> {
    let Some(slot_key) = self.set.get(key).copied() else {
      return IdleResume::default();
    };
    let Some((id, slot_idx)) = self.with_slot(key, |slot| (slot.id(), slot.slot_idx)) else {
      return IdleResume::default();
    };
    self.remove_slot(slot_idx);
    self.unschedule_key(key);
    if hup {
      let _ = self.set.close(key);
      if let Some(slot) = self.slots.remove(slot_key)
        && let IdleOverlayState::Deep(deep) = &slot.overlay
      {
        self.release_deep(deep);
      }
      // The released slot may have emptied a slab page, so the flag is
      // decided after the set changed instead of before it.
      self.mark_reclaim_dirty();
      return IdleResume::closed(id);
    }
    let (io, slot_key) = match self.set.unpark_with(key) {
      Ok(pair) => pair,
      Err(err) => {
        let _ = self.set.close(key);
        if let Some(slot) = self.slots.remove(slot_key)
          && let IdleOverlayState::Deep(deep) = &slot.overlay
        {
          self.release_deep(deep);
        }
        self.mark_reclaim_dirty();
        return IdleResume::failed(id, Error::from(err));
      }
    };
    // The slot left the set, which may have emptied a slab page.
    self.mark_reclaim_dirty();
    let Some(slot) = self.slots.remove(slot_key) else {
      return IdleResume::failed(id, Error::State("idle slot missing after unpark"));
    };
    let IdleSlot {
      mut session,
      tls,
      abort,
      abort_token,
      overlay,
      ..
    } = slot;
    let abort = if abort {
      let source = AbortSource::new();
      source.abort();
      source.token()
    } else {
      abort_token
    };
    match overlay {
      IdleOverlayState::None => {}
      IdleOverlayState::Hot(overlay) => {
        if let Err(err) = session.rehydrate_overlay(&overlay.payload) {
          return IdleResume::failed(id, Error::from_base(err));
        }
      }
      IdleOverlayState::Deep(deep) => {
        let outcome = if deep.block_idx == u32::MAX {
          session.rehydrate_overlay(&[])
        } else {
          let payload = self.arena.slice(&deep);
          session.rehydrate_overlay(payload)
        };
        self.release_deep(&deep);
        if let Err(err) = outcome {
          return IdleResume::failed(id, Error::from_base(err));
        }
      }
    }
    IdleResume::resumed(ResumedConn {
      id,
      io,
      tls,
      abort,
      rx_prefix: Vec::new(),
      session,
    })
  }
}
