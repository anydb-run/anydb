//! Generic three-tier per-core idle connection dehydration pool.
//!
//! Tier 0 (active) sessions dehydrate at clean protocol boundaries into Tier 1
//! (`IdleSlot<S>` stored inline inside [`IdleTcpSet`]). A 1 Hz coarse sweep
//! enforces `idle_session_timeout` and `AbortToken` cancellations, and promotes
//! long-idle overlays into Tier 2A. Cold overlays are packed into a few shared
//! multi-mebibyte [`PageArena`] blocks: one VMAs per block instead of one per
//! connection, so a million parked connections stay far below
//! `vm.max_map_count`.

use core::{
  cell::Cell,
  mem::{replace, size_of},
  time::Duration,
};
use std::{rc::Rc, time::Instant};

use anydb_base::now_us;
use anydb_engine_spi::{DehydratedOverlay, IdleParkReq, IdleSessionSpi, IdleTls, ResumedConn};
use hio::{
  ReclaimHook, ReclaimId,
  buf::{PageArena, page_byte},
  idle::{IdleEvent, IdleKey, IdleTcpSet, idle_set_with},
  sync::{AbortToken, Notify},
  try_register_reclaim, unregister_reclaim,
};

use crate::error::{Error, Result};

/// Size of one shared Tier 2A arena block.
const DEEP_BLOCK_BYTE: usize = 4 * 1024 * 1024;
/// Parked connections one coarse sweep inspects before yielding the core.
const SWEEP_BUDGET: usize = 4096;

/// Current coarse Unix wall-clock timestamp in milliseconds.
#[inline]
pub fn unix_now_ms() -> u64 {
  u64::try_from(now_us()).unwrap_or(0) / 1000
}

/// Shared flag set by the 1 Hz executor reclaim tick.
///
/// The hook cannot borrow the idle set (it may run between polls of the owning
/// task), so it only records that a reclaim pass is due and wakes the driver
/// loop. The pool consumes the flag from its own loop and then releases slab
/// pages, including after the last parked connection disappeared.
struct ReclaimTick {
  /// Whether a reclaim pass is due.
  due: Cell<bool>,
  /// Driver wake-up so an empty pool still runs the 1 Hz reclaim pass.
  wake: Rc<Notify>,
}

impl ReclaimTick {
  /// Creates a flag that is not yet due and wakes `wake` when it fires.
  fn new(wake: Rc<Notify>) -> Self {
    Self {
      due: Cell::new(false),
      wake,
    }
  }
}

impl ReclaimHook for ReclaimTick {
  #[inline]
  fn on_reclaim(&self, _now_ns: u64) {
    self.due.set(true);
    self.wake.notify_one();
  }
}

/// Tier 2A cold overlay handle inside a shared arena block.
struct DeepOverlay {
  /// Session epoch captured at dehydration time.
  pub epoch: u64,
  /// Index of the shared arena block holding the payload.
  block_idx: usize,
  /// Byte offset inside the block.
  offset: usize,
  /// Valid byte count at `offset`.
  len: usize,
}

impl DeepOverlay {
  /// Resident bytes attributed to this overlay for the retention report.
  #[inline]
  fn overlay_byte(&self) -> usize {
    if self.len == 0 {
      return 0;
    }
    self.len.next_multiple_of(page_byte())
  }
}

/// One shared anonymous mapping holding packed cold overlays.
struct ArenaBlock {
  /// Mapping all overlays of this block are packed into.
  arena: PageArena,
  /// Bytes allocated from the front of the mapping.
  used: usize,
  /// Number of live overlays in this block.
  live_cnt: usize,
}

/// Shared compact arena used by every Tier 2A overlay of one core.
///
/// Overlays are packed back to back in a few multi-MiB mappings. A block that
/// loses its last overlay returns its physical pages to the kernel while the
/// address space stays reusable; a dedicated block is only created for an
/// overlay larger than one shared block.
struct DeepArena {
  /// Shared blocks in allocation order.
  block_li: Vec<ArenaBlock>,
}

impl DeepArena {
  /// Creates an arena with no mapping yet.
  const fn new() -> Self {
    Self {
      block_li: Vec::new(),
    }
  }

  /// Packs `overlay` into the first block with room, or a fresh block.
  fn store(&mut self, overlay: &DehydratedOverlay) -> Result<DeepOverlay> {
    let len = overlay.payload.len();
    if len == 0 {
      return Ok(DeepOverlay {
        epoch: overlay.epoch,
        block_idx: usize::MAX,
        offset: 0,
        len: 0,
      });
    }
    for (block_idx, block) in self.block_li.iter_mut().enumerate() {
      if block.arena.len() - block.used >= len {
        let offset = block.used;
        block.arena.as_mut_slice()[offset..offset + len].copy_from_slice(&overlay.payload);
        block.used += len;
        block.live_cnt += 1;
        return Ok(DeepOverlay {
          epoch: overlay.epoch,
          block_idx,
          offset,
          len,
        });
      }
    }
    let cap = if len > DEEP_BLOCK_BYTE {
      len
    } else {
      DEEP_BLOCK_BYTE
    };
    let mut arena = PageArena::try_new(cap)?;
    arena.as_mut_slice()[..len].copy_from_slice(&overlay.payload);
    let block_idx = self.block_li.len();
    self.block_li.push(ArenaBlock {
      arena,
      used: len,
      live_cnt: 1,
    });
    Ok(DeepOverlay {
      epoch: overlay.epoch,
      block_idx,
      offset: 0,
      len,
    })
  }

  /// Borrows the packed payload of `deep`.
  fn slice(&self, deep: &DeepOverlay) -> &[u8] {
    let block = &self.block_li[deep.block_idx];
    &block.arena.as_slice()[deep.offset..deep.offset + deep.len]
  }

  /// Releases one packed overlay and discards its block once it is empty.
  fn release(&mut self, deep: &DeepOverlay) {
    if deep.block_idx == usize::MAX {
      return;
    }
    let block = &mut self.block_li[deep.block_idx];
    block.live_cnt = block.live_cnt.saturating_sub(1);
    if block.live_cnt == 0 {
      let used = block.used;
      let _ = block.arena.discard_range(0, used);
      block.used = 0;
    }
  }

  /// Drops trailing dedicated blocks and returns empty shared blocks to the kernel.
  fn reclaim(&mut self) {
    for block in &mut self.block_li {
      if block.live_cnt == 0 && block.used != 0 {
        let used = block.used;
        let _ = block.arena.discard_range(0, used);
        block.used = 0;
      }
    }
    while self
      .block_li
      .last()
      .is_some_and(|block| block.live_cnt == 0 && block.arena.len() > DEEP_BLOCK_BYTE)
    {
      self.block_li.pop();
    }
  }
}

/// Serialized overlay retained by one parked connection.
enum IdleOverlayState {
  /// No overlay is retained.
  None,
  /// Tier 1 hot serialized overlay.
  Hot(Box<DehydratedOverlay>),
  /// Tier 2A cold overlay packed into the shared arena.
  Deep(Box<DeepOverlay>),
}

/// One dehydrated connection stored inline inside [`IdleTcpSet`].
pub struct IdleSlot<S> {
  /// Position in `key_li`, maintained by O(1) swap-remove.
  slot_idx: usize,
  /// Unique connection identifier owned by the caller.
  id: u64,
  /// Protocol-specific compact session payload.
  pub session: S,
  /// Parked TLS mode and optional userspace state.
  pub tls: IdleTls,
  /// Abort broadcast observed while parked.
  pub abort: AbortToken,
  /// Tier 1 hot or Tier 2A cold serialized overlay.
  overlay: IdleOverlayState,
  /// Monotonic millisecond deadline when `idle_session_timeout` expires (`0` = unlimited).
  idle_deadline_ms: u64,
  /// Monotonic millisecond deadline when Tier 1 moves to Tier 2A (`0` = disabled).
  deep_at_ms: u64,
}

/// Hard ceiling for the fixed per-connection slot metadata of Tier 1.
const IDLE_SLOT_META_LIMIT_BYTE: usize = 112;

/// Fixed metadata bytes of one parked slot, excluding the protocol session `S`.
///
/// The Tier 1 slot and the Tier 2A handle share this fixed footprint; the
/// protocol payload is counted separately so every engine meets the same
/// 112-byte metadata ceiling.
pub const IDLE_SLOT_META_BYTE: usize = size_of::<IdleSlot<()>>();

const _: () = assert!(IDLE_SLOT_META_BYTE <= IDLE_SLOT_META_LIMIT_BYTE);

impl<S> IdleSlot<S> {
  /// Returns the caller-assigned connection identifier.
  #[inline]
  pub const fn id(&self) -> u64 {
    self.id
  }

  /// Resident bytes retained by the Tier 1 hot payload or the Tier 2A arena.
  ///
  /// Tier 1 reports the exact payload capacity. Tier 2A reports the page
  /// granule that still holds encoded bytes; the deep-sleep transition shares
  /// one mapping across many overlays and returns an empty block to the kernel.
  #[inline]
  pub fn overlay_byte(&self) -> usize {
    match &self.overlay {
      IdleOverlayState::None => 0,
      IdleOverlayState::Hot(overlay) => overlay.payload.len(),
      IdleOverlayState::Deep(deep) => deep.overlay_byte(),
    }
  }

  /// Recomputes both monotonic deadlines after an inline request was served.
  pub(crate) fn rearm_deadline(&mut self, now_ms: u64, idle_timeout_ms: u64, deep_delay_ms: u64) {
    self.idle_deadline_ms = deadline_after(now_ms, idle_timeout_ms);
    if self.deep_at_ms != 0 {
      self.deep_at_ms = deadline_after(now_ms, deep_delay_ms);
    }
  }
}

/// Turns a relative millisecond duration into a monotonic deadline (`0` = disabled).
#[inline]
fn deadline_after(now_ms: u64, delay_ms: u64) -> u64 {
  if delay_ms == 0 {
    0
  } else {
    now_ms.saturating_add(delay_ms)
  }
}

/// Result of removing one connection from [`IdleConnPool`].
pub enum IdleTake<S> {
  /// The connection is ready to resume execution.
  Resumed(Box<ResumedConn<S>>),
  /// The peer hung up while parked; caller releases resources for `id`.
  Closed(u64),
}

/// Outcome of resolving one idle readiness event.
pub struct IdleResume<S> {
  /// Resumed connection or peer hangup notification.
  pub take: Option<IdleTake<S>>,
  /// Connection identifier whose slot must still be released after an unpark or rehydrate error.
  pub lost_id: Option<u64>,
  /// Unpark or rehydrate failure, if any.
  pub err: Option<Error>,
}

impl<S> Default for IdleResume<S> {
  fn default() -> Self {
    Self {
      take: None,
      lost_id: None,
      err: None,
    }
  }
}

impl<S> IdleResume<S> {
  /// Reports a connection removed because the peer hung up.
  fn closed(id: u64) -> Self {
    Self {
      take: Some(IdleTake::Closed(id)),
      lost_id: None,
      err: None,
    }
  }

  /// Reports a connection resumed cleanly.
  fn resumed(conn: ResumedConn<S>) -> Self {
    Self {
      take: Some(IdleTake::Resumed(Box::new(conn))),
      lost_id: None,
      err: None,
    }
  }

  /// Reports an unpark or rehydrate failure without leaking `id`.
  fn failed(id: u64, err: Error) -> Self {
    Self {
      take: None,
      lost_id: Some(id),
      err: Some(err),
    }
  }
}

/// Batch outcome returned by [`IdleConnPool::sweep`] or [`IdleConnPool::drain_all`].
pub struct IdleSweep<S> {
  /// Expired, aborted or drained connections returned for graceful termination.
  pub resumed_li: Vec<ResumedConn<S>>,
  /// Removed connection identifiers whose slot must still be released.
  pub lost_id_li: Vec<u64>,
  /// First deep-sleep, unpark or rehydrate error encountered, if any.
  pub first_err: Option<Error>,
}

impl<S> Default for IdleSweep<S> {
  fn default() -> Self {
    Self {
      resumed_li: Vec::new(),
      lost_id_li: Vec::new(),
      first_err: None,
    }
  }
}

impl<S> IdleSweep<S> {
  /// Folds one resolved connection into this sweep outcome.
  fn absorb(&mut self, outcome: IdleResume<S>) {
    match outcome.take {
      Some(IdleTake::Resumed(resumed)) => self.resumed_li.push(*resumed),
      Some(IdleTake::Closed(id)) => self.lost_id_li.push(id),
      None => {}
    }
    if let Some(id) = outcome.lost_id {
      self.lost_id_li.push(id);
    }
    if self.first_err.is_none() {
      self.first_err = outcome.err;
    }
  }
}

/// Result of awaiting [`IdleConnPool::next_event_into`] or [`IdleConnPool::next_event`].
pub enum IdleWake {
  /// `n` ready events were written into the caller buffer.
  Ready(usize),
  /// The coarse sweep interval elapsed.
  Sweep,
}

/// Swaps the tail key into `slot_idx` and returns the moved key, if any.
fn swap_remove_slot(key_li: &mut Vec<IdleKey>, slot_idx: usize) -> Option<IdleKey> {
  let last = key_li.len().checked_sub(1)?;
  if slot_idx > last {
    return None;
  }
  key_li.swap_remove(slot_idx);
  (slot_idx < last).then(|| key_li[slot_idx])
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
  /// Parked sockets with inline [`IdleSlot<S>`] metadata.
  set: IdleTcpSet<IdleSlot<S>>,
  /// Live keys in `set`, enabling linear coarse sweeps and O(1) swap-remove.
  key_li: Vec<IdleKey>,
  /// Reusable scratch event buffer for [`IdleTcpSet::wait_ready`].
  event_li: Vec<IdleEvent>,
  /// Shared Tier 2A overlay arena.
  arena: DeepArena,
  /// Next key inspected by the budgeted coarse sweep.
  sweep_cursor: usize,
  /// Coarse sweep interval (typically 1 Hz).
  sweep: Duration,
  /// Monotonic instant of the pool creation, the base of every parked deadline.
  start: Instant,
  /// Monotonic instant of the next coarse sweep.
  next_sweep: Instant,
  /// 1 Hz reclaim flag shared with the executor tick.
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
    Self::new_with_notify(sweep, batch, Rc::new(Notify::new()))
  }

  /// Creates an empty idle pool whose reclaim tick also wakes `wake`.
  ///
  /// A driver loop that parks on the same [`Notify`] keeps reaping slab pages
  /// even after the last parked connection disappeared.
  ///
  /// # Errors
  ///
  /// Returns the driver failure of the underlying idle set.
  pub(crate) fn new_with_notify(sweep: Duration, batch: usize, wake: Rc<Notify>) -> Result<Self> {
    let set = idle_set_with()?;
    let reclaim = Rc::new(ReclaimTick::new(wake));
    // Without a current executor the hook cannot be armed; the pool still
    // reclaims on its own sweep, so this is not an error.
    let reclaim_id = try_register_reclaim(reclaim.clone()).ok();
    let start = Instant::now();
    Ok(Self {
      set,
      key_li: Vec::new(),
      event_li: vec![
        IdleEvent {
          key: IdleKey::from_u64(0),
          hup: false,
        };
        batch.max(1)
      ],
      arena: DeepArena::new(),
      sweep_cursor: 0,
      sweep,
      start,
      next_sweep: start + sweep,
      reclaim,
      reclaim_id,
    })
  }

  /// Current monotonic millisecond timestamp of this pool.
  #[inline]
  pub(crate) fn now_ms(&self) -> u64 {
    u64::try_from(self.start.elapsed().as_millis()).unwrap_or(u64::MAX)
  }

  /// Dehydrates `req.session` and parks `req.io` inside [`IdleTcpSet`].
  ///
  /// # Errors
  ///
  /// Returns [`Error::IdleWouldBlock`] if `can_dehydrate()` is false,
  /// [`Error::State`] if `io.has_buffered_read()` is true, or driver errors.
  pub fn park(&mut self, id: u64, req: IdleParkReq<S>) -> Result<()> {
    self.park_keyed(id, req).map(|_key| ())
  }

  /// Dehydrates `req.session`, parks `req.io`, and returns the assigned key.
  ///
  /// The key addresses the parked connection for the inline fast path
  /// ([`Self::try_recv`], [`Self::try_send`], [`Self::rearm`]).
  ///
  /// # Errors
  ///
  /// Same conditions as [`Self::park`].
  pub fn park_keyed(&mut self, id: u64, mut req: IdleParkReq<S>) -> Result<IdleKey> {
    if !req.session.can_dehydrate() {
      return Err(Error::IdleWouldBlock);
    }
    if req.io.has_buffered_read() {
      return Err(Error::State("idle stream still has buffered bytes"));
    }
    let now_ms = self.now_ms();
    let idle_deadline_ms = deadline_after(now_ms, req.session.idle_timeout_ms());
    let overlay = req
      .session
      .dehydrate_overlay()
      .map_or(IdleOverlayState::None, |overlay| {
        IdleOverlayState::Hot(Box::new(overlay))
      });
    let slot = IdleSlot {
      slot_idx: self.key_li.len(),
      id,
      session: req.session,
      tls: req.tls,
      abort: req.abort,
      overlay,
      idle_deadline_ms,
      deep_at_ms: deadline_after(now_ms, req.deep_delay_ms),
    };
    let key = self
      .set
      .park_with(req.io, slot)
      .map_err(|(_stream, err)| Error::from(err))?;
    self.key_li.push(key);
    Ok(key)
  }

  /// Borrows the metadata of one parked connection.
  #[inline]
  pub fn slot(&self, key: IdleKey) -> Option<&IdleSlot<S>> {
    self.set.get(key)
  }

  /// Mutably borrows the metadata of one parked connection.
  #[inline]
  pub fn slot_mut(&mut self, key: IdleKey) -> Option<&mut IdleSlot<S>> {
    self.set.get_mut(key)
  }

  /// Key of the parked connection with `id`, if any.
  pub fn key_for_id(&self, id: u64) -> Option<IdleKey> {
    self
      .key_li
      .iter()
      .copied()
      .find(|key| self.set.get(*key).is_some_and(|slot| slot.id() == id))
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
    self.set.rearm(key).map_err(Error::from)
  }

  /// Consumes the 1 Hz reclaim tick and releases idle slab pages when due.
  ///
  /// Returns whether the tick was due and the reclamation pass ran.
  pub fn reclaim_tick(&mut self) -> bool {
    if !self.reclaim.due.replace(false) {
      return false;
    }
    let _freed = self.reclaim_idle();
    true
  }

  /// Waits for socket readiness or the coarse sweep timer without allocating.
  ///
  /// The sweep deadline is checked before parking, so a busy readiness source
  /// can never starve the 1 Hz timeout scan in the left-biased `select`.
  ///
  /// # Errors
  ///
  /// Returns the driver failure of the readiness wait.
  pub(crate) async fn next_event_into(&mut self, out: &mut Vec<IdleEvent>) -> Result<IdleWake> {
    let now = Instant::now();
    if now >= self.next_sweep {
      self.next_sweep = now + self.sweep;
      return Ok(IdleWake::Sweep);
    }
    let cnt = self.set.wait_ready(out.as_mut_slice()).await?;
    Ok(IdleWake::Ready(cnt))
  }

  /// Waits for socket readiness or the coarse sweep timer.
  ///
  /// Convenience wrapper over [`Self::next_event_into`] that keeps the events
  /// in the pool buffer; call [`Self::event_slice`] to observe them.
  ///
  /// # Errors
  ///
  /// Returns the driver failure of the readiness wait.
  pub async fn next_event(&mut self) -> Result<IdleWake> {
    let now = Instant::now();
    if now >= self.next_sweep {
      self.next_sweep = now + self.sweep;
      return Ok(IdleWake::Sweep);
    }
    let cnt = self.set.wait_ready(self.event_li.as_mut_slice()).await?;
    Ok(IdleWake::Ready(cnt))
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
    let overlay = {
      let Some(slot) = self.set.get_mut(key) else {
        return Ok(());
      };
      match &slot.overlay {
        IdleOverlayState::Hot(_) => match replace(&mut slot.overlay, IdleOverlayState::None) {
          IdleOverlayState::Hot(overlay) => *overlay,
          _ => unreachable!("the overlay was just observed as hot"),
        },
        IdleOverlayState::None | IdleOverlayState::Deep(_) => return Ok(()),
      }
    };
    match self.arena.store(&overlay) {
      Ok(deep) => {
        if let Some(slot) = self.set.get_mut(key) {
          slot.overlay = IdleOverlayState::Deep(Box::new(deep));
        }
        Ok(())
      }
      Err(err) => {
        if let Some(slot) = self.set.get_mut(key) {
          slot.overlay = IdleOverlayState::Hot(Box::new(overlay));
        }
        Err(err)
      }
    }
  }

  /// Scans a bounded slice of parked connections for abort/expiry and coldens
  /// overlays whose deep deadline elapsed.
  pub fn sweep(&mut self) -> IdleSweep<S> {
    let now_ms = self.now_ms();
    let mut out = IdleSweep::default();
    let total = self.key_li.len();
    if total == 0 {
      self.sweep_cursor = 0;
      return out;
    }
    let budget = SWEEP_BUDGET.min(total);
    let start = self.sweep_cursor.min(total - 1);
    let mut expired_li = Vec::new();
    for step in 0..budget {
      let key = self.key_li[(start + step) % total];
      let Some(slot) = self.set.get(key) else {
        continue;
      };
      if slot.abort.is_aborted() || (slot.idle_deadline_ms != 0 && slot.idle_deadline_ms <= now_ms)
      {
        expired_li.push(key);
      } else if matches!(&slot.overlay, IdleOverlayState::Hot(_))
        && slot.deep_at_ms != 0
        && slot.deep_at_ms <= now_ms
        && let Err(err) = self.deep_sleep_key(key)
        && out.first_err.is_none()
      {
        out.first_err = Some(err);
      }
    }
    self.sweep_cursor = (start + budget) % self.key_li.len().max(1);
    out.resumed_li.reserve(expired_li.len());
    for key in expired_li {
      out.absorb(self.resume_key(key, false));
    }
    out
  }

  /// Unparks and rehydrates every parked connection for graceful shutdown.
  pub(crate) fn drain_all(&mut self) -> IdleSweep<S> {
    let mut out = IdleSweep {
      resumed_li: Vec::with_capacity(self.key_li.len()),
      ..IdleSweep::default()
    };
    while let Some(&key) = self.key_li.last() {
      let before = self.key_li.len();
      out.absorb(self.resume_key(key, false));
      if self.key_li.len() == before {
        // A stale key has no slot left; drop it so the loop always advances.
        self.key_li.pop();
      }
    }
    out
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

  /// Resident bytes retained by every parked overlay.
  ///
  /// Tier 1 reports the exact encoded length; Tier 2A reports the cold payload
  /// page granule. Shared Tier 2A blocks are reused across many connections,
  /// so the real mapping count stays far below one VMA per connection.
  pub fn overlay_byte(&self) -> usize {
    self
      .key_li
      .iter()
      .filter_map(|key| self.set.get(*key))
      .map(IdleSlot::overlay_byte)
      .sum()
  }

  /// Releases empty slab and wake pages after a burst of disconnections.
  #[inline]
  pub fn reclaim_idle(&mut self) -> usize {
    let freed = self.set.reclaim_idle();
    self.arena.reclaim();
    let live = self.key_li.len();
    if live == 0 {
      self.key_li = Vec::new();
    } else if self.key_li.capacity() > live.saturating_mul(2) {
      self.key_li.shrink_to(live);
    }
    freed
  }

  /// Closes one parked connection without re-adopting it into the reactor.
  ///
  /// Returns the connection identifier that was released.
  pub(crate) fn close_key(&mut self, key: IdleKey) -> Option<u64> {
    let (id, slot_idx) = self.set.get(key).map(|slot| (slot.id, slot.slot_idx))?;
    self.remove_slot(slot_idx);
    let slot = self.set.close(key)?;
    if let IdleOverlayState::Deep(deep) = &slot.overlay {
      self.arena.release(deep);
    }
    Some(id)
  }

  /// Removes `slot_idx` from `key_li` and updates the swapped tail's `slot_idx`.
  fn remove_slot(&mut self, slot_idx: usize) {
    if let Some(moved) = swap_remove_slot(&mut self.key_li, slot_idx)
      && let Some(slot) = self.set.get_mut(moved)
    {
      slot.slot_idx = slot_idx;
    }
  }

  /// Unparks one connection and restores its dehydrated overlay, if any.
  fn resume_key(&mut self, key: IdleKey, hup: bool) -> IdleResume<S> {
    let Some((id, slot_idx)) = self.set.get(key).map(|slot| (slot.id, slot.slot_idx)) else {
      return IdleResume::default();
    };
    self.remove_slot(slot_idx);
    if hup {
      if let Some(slot) = self.set.close(key)
        && let IdleOverlayState::Deep(deep) = &slot.overlay
      {
        self.arena.release(deep);
      }
      return IdleResume::closed(id);
    }
    let (io, slot) = match self.set.unpark_with(key) {
      Ok(pair) => pair,
      Err(err) => return IdleResume::failed(id, Error::from(err)),
    };
    let IdleSlot {
      mut session,
      tls,
      abort,
      overlay,
      ..
    } = slot;
    match overlay {
      IdleOverlayState::None => {}
      IdleOverlayState::Hot(overlay) => {
        if let Err(err) = session.rehydrate_overlay(overlay.epoch, &overlay.payload) {
          return IdleResume::failed(id, Error::from_base(err));
        }
      }
      IdleOverlayState::Deep(deep) => {
        let outcome = if deep.block_idx == usize::MAX {
          session.rehydrate_overlay(deep.epoch, &[])
        } else {
          let payload = self.arena.slice(&deep);
          session.rehydrate_overlay(deep.epoch, payload)
        };
        self.arena.release(&deep);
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
