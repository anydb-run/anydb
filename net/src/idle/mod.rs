//! Generic three-tier per-core idle connection dehydration pool.
//!
//! Tier 0 (active) sessions dehydrate at clean protocol boundaries into Tier 1
//! (`IdleSlot<S>` stored inline inside [`IdleTcpSet`]). A 1 Hz coarse sweep
//! enforces `idle_session_timeout` and `AbortToken` cancellations, and promotes
//! long-idle overlays into Tier 2A. Cold overlays are packed into a few shared
//! multi-mebibyte page-arena blocks: one VMA per block instead of one per
//! connection, so a million parked connections stay far below
//! `vm.max_map_count`.

mod arena;
mod outcome;

use core::{
  cell::{Cell, RefCell},
  mem::{replace, size_of},
  time::Duration,
};
use std::{rc::Rc, time::Instant};

use anydb_engine_spi::{DehydratedOverlay, IdleParkReq, IdleSessionSpi, IdleTls, ResumedConn};
use hio::{
  ReclaimHook, ReclaimId,
  idle::{IdleEvent, IdleKey, IdleTcpSet, idle_set_with},
  sync::{AbortToken, mpsc},
  time::{sleep, timeout_at},
  try_register_reclaim, unregister_reclaim,
};
use hio_trait::ErrorKind;
pub use outcome::{IdleResume, IdleSweep, IdleTake};

use self::arena::{DeepArena, DeepOverlay};
use crate::{
  error::{Error, Result},
  server::CoreStat,
};

/// Parked connections one coarse sweep inspects before yielding the core.
const SWEEP_BUDGET: usize = 4096;
/// Detach probes a park attempt makes while a cancelled request is retiring.
const PARK_PROBE_CNT: usize = 8;
/// Pause between detach probes, long enough for one reactor turn.
const PARK_PROBE_PAUSE: Duration = Duration::from_millis(1);

/// Shared flag set by the 1 Hz executor reclaim tick.
///
/// The hook cannot borrow the idle set (it may run between polls of the owning
/// task), so it only records that a reclaim pass is due and wakes the driver
/// loop. The pool consumes the flag from its own loop and then releases slab
/// pages, including after the last parked connection disappeared.
struct ReclaimTick {
  /// Whether a reclaim pass is due.
  due: Cell<bool>,
  /// Whether slab pages or arena blocks may still need a reclaim pass.
  dirty: Cell<bool>,
  /// Driver wake-up so an empty pool still runs the 1 Hz reclaim pass.
  wake: mpsc::Sender<()>,
  /// Live connection counters shared with the owning core server.
  stat: RefCell<CoreStat>,
}

impl ReclaimTick {
  /// Creates a flag that is not yet due and wakes the driver when it fires.
  fn new(wake: mpsc::Sender<()>, stat: CoreStat) -> Self {
    Self {
      due: Cell::new(false),
      dirty: Cell::new(false),
      wake,
      stat: RefCell::new(stat),
    }
  }

  /// Publishes a replacement counter pair, for example when a launcher shares
  /// its own [`CoreStat`] after the pool was built.
  fn set_stat(&self, stat: CoreStat) {
    *self.stat.borrow_mut() = stat;
  }
}

impl ReclaimHook for ReclaimTick {
  #[inline]
  fn on_reclaim(&self, _now_ns: u64) {
    self.due.set(true);
    // A full one-slot ring already carries a pending wake, so dropping this
    // token cannot leave the driver asleep with reclamation still due.
    let _ = self.wake.try_send(());
  }

  /// A clean core with no active or parked connection has nothing to release,
  /// so the executor can park unbounded instead of spinning a 1 Hz tick. A
  /// dirty pool keeps the tick armed until the final reclaim pass runs.
  #[inline]
  fn has_reclaim(&self) -> bool {
    if self.dirty.get() {
      return true;
    }
    let stat = self.stat.borrow();
    stat.active() != 0 || stat.idle() != 0
  }
}

/// Serialized overlay retained by one parked connection.
///
/// Both tiers live inline: a million parked connections thus hold no
/// per-connection overlay wrapper allocation, and a cold Tier 2A slot carries
/// only the arena block index, offset and length.
enum IdleOverlayState {
  /// No overlay is retained.
  None,
  /// Tier 1 hot serialized overlay.
  Hot(DehydratedOverlay),
  /// Tier 2A cold overlay packed into the shared arena.
  Deep(DeepOverlay),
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
  /// Parked sockets whose metadata a settled park fills in after detaching.
  set: IdleTcpSet<Option<IdleSlot<S>>>,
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
    let (wake, _rx) = mpsc::channel(1);
    Self::new_with_wake(sweep, batch, wake, CoreStat::new())
  }

  /// Creates an empty idle pool whose reclaim tick also wakes the driver.
  ///
  /// A driver loop that awaits the paired receiver keeps reaping slab pages
  /// even after the last parked connection disappeared. `stat` lets the reclaim
  /// hook stay dormant while the core owns no active or parked connection.
  ///
  /// # Errors
  ///
  /// Returns the driver failure of the underlying idle set.
  pub(crate) fn new_with_wake(
    sweep: Duration,
    batch: usize,
    wake: mpsc::Sender<()>,
    stat: CoreStat,
  ) -> Result<Self> {
    let set = idle_set_with()?;
    let reclaim = Rc::new(ReclaimTick::new(wake, stat));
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

  /// Dehydrates `req.session` and parks `req.io` inside [`IdleTcpSet`].
  ///
  /// # Errors
  ///
  /// Returns [`Error::IdleWouldBlock`] if `can_dehydrate()` is false or a
  /// driver error when the socket cannot join the idle set.
  pub fn park(&mut self, id: u64, req: IdleParkReq<S>) -> Result<()> {
    self.park_keyed(id, req).map(|_key| ())
  }

  /// Parks one connection only after its transport is provably detachable.
  ///
  /// A cancelled readiness wait keeps a driver reference on the descriptor
  /// until the reactor retires it; only that `WouldBlock` is retried.
  ///
  /// # Errors
  ///
  /// Returns [`Error::IdleWouldBlock`] when the transport stays busy for every
  /// probe, or a driver error when the socket cannot join the idle set.
  pub async fn park_settled(&mut self, id: u64, mut req: IdleParkReq<S>) -> Result<()> {
    if !req.session.can_dehydrate() {
      return Err(Error::IdleWouldBlock);
    }
    for attempt in 0..PARK_PROBE_CNT {
      match self.set.park_with(req.io, None) {
        Ok(key) => {
          let slot = self.make_slot(id, req.session, req.tls, req.abort, req.deep_delay_ms);
          let Some(dst) = self.set.get_mut(key) else {
            self.set.close(key);
            return Err(Error::State("idle slot missing after park"));
          };
          *dst = Some(slot);
          self.key_li.push(key);
          self.mark_reclaim_dirty();
          return Ok(());
        }
        Err((stream, err)) => {
          if err.kind() != ErrorKind::WouldBlock {
            return Err(Error::from(err));
          }
          req.io = stream;
          if attempt + 1 == PARK_PROBE_CNT {
            break;
          }
          sleep(PARK_PROBE_PAUSE).await;
        }
      }
    }
    Err(Error::IdleWouldBlock)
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
      slot_idx: self.key_li.len(),
      id,
      session,
      tls,
      abort,
      overlay,
      idle_deadline_ms,
      deep_at_ms: deadline_after(now_ms, deep_delay_ms),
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
    if !req.session.can_dehydrate() {
      return Err(Error::IdleWouldBlock);
    }
    let slot = self.make_slot(id, req.session, req.tls, req.abort, req.deep_delay_ms);
    let key = self
      .set
      .park_with(req.io, Some(slot))
      .map_err(|(_stream, err)| Error::from(err))?;
    self.key_li.push(key);
    self.mark_reclaim_dirty();
    Ok(key)
  }

  /// Borrows the metadata of one parked connection.
  #[inline]
  pub fn slot(&self, key: IdleKey) -> Option<&IdleSlot<S>> {
    self.set.get(key).and_then(Option::as_ref)
  }

  /// Mutably borrows the metadata of one parked connection.
  #[inline]
  pub fn slot_mut(&mut self, key: IdleKey) -> Option<&mut IdleSlot<S>> {
    self.set.get_mut(key).and_then(Option::as_mut)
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

  /// Arms the 1 Hz reclaim hook and records pending slab or arena reclamation.
  ///
  /// The hook is registered lazily: an empty pool that never parked anything
  /// keeps `hio_exec::ReclaimHookList::next_reclaim_ns()` at `None`, so a clean
  /// idle core never wakes once per second.
  fn mark_reclaim_dirty(&mut self) {
    self.reclaim.dirty.set(true);
    if self.reclaim_id.is_none() {
      let hook = Rc::clone(&self.reclaim);
      // Without a current executor the hook cannot be armed; the pool still
      // reclaims on its own sweep, so this is not an error.
      self.reclaim_id = try_register_reclaim(hook).ok();
    }
  }

  /// Unloads the 1 Hz hook once the pool owns no parked connection and the
  /// arena released every cold overlay.
  fn settle_reclaim(&mut self) {
    if !self.is_empty() || !self.arena.is_empty() {
      return;
    }
    self.reclaim.dirty.set(false);
    if let Some(id) = self.reclaim_id.take() {
      let _ = unregister_reclaim(id);
    }
  }

  /// Consumes the 1 Hz reclaim tick and releases idle slab pages when due.
  ///
  /// Returns whether the tick was due and the reclamation pass ran.
  pub fn reclaim_tick(&mut self) -> bool {
    if !self.reclaim.due.replace(false) {
      return false;
    }
    let _freed = self.reclaim_idle();
    self.settle_reclaim();
    true
  }

  /// Consumes an elapsed coarse sweep deadline and reports whether any idle
  /// connection needs scanning.
  ///
  /// Advancing `next_sweep` here prevents a tight busy loop when the caller
  /// runs the sweep directly instead of re-entering [`Self::next_event_into`].
  #[inline]
  pub(crate) fn take_sweep_due(&mut self) -> bool {
    let now = Instant::now();
    if now < self.next_sweep {
      return false;
    }
    self.next_sweep = now + self.sweep;
    !self.is_empty()
  }

  /// Waits for socket readiness or the coarse sweep timer without allocating.
  ///
  /// The readiness wait races the sweep deadline instead of parking on the
  /// socket alone, so a quiet pool still returns [`IdleWake::Sweep`] on time.
  /// Fields are passed separately so a cancelled wait never loses the caller's
  /// event buffer.
  ///
  /// # Errors
  ///
  /// Returns the driver failure of the readiness wait.
  pub(crate) async fn next_event_into(
    set: &mut IdleTcpSet<Option<IdleSlot<S>>>,
    sweep: Duration,
    next_sweep: &mut Instant,
    out: &mut Vec<IdleEvent>,
  ) -> Result<IdleWake> {
    let now = Instant::now();
    if now >= *next_sweep {
      *next_sweep = now + sweep;
      return Ok(IdleWake::Sweep);
    }
    let deadline = *next_sweep;
    match timeout_at(deadline, set.wait_ready(out.as_mut_slice())).await {
      Ok(Ok(cnt)) => Ok(IdleWake::Ready(cnt)),
      Ok(Err(err)) => Err(Error::from(err)),
      Err(_) => {
        *next_sweep = Instant::now() + sweep;
        Ok(IdleWake::Sweep)
      }
    }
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
    Self::next_event_into(
      &mut self.set,
      self.sweep,
      &mut self.next_sweep,
      &mut self.event_li,
    )
    .await
  }

  /// Publishes the counter pair the reclaim hook consults.
  pub(crate) fn set_stat(&self, stat: CoreStat) {
    self.reclaim.set_stat(stat);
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
      let Some(slot) = self.set.get_mut(key).and_then(Option::as_mut) else {
        return Ok(());
      };
      match replace(&mut slot.overlay, IdleOverlayState::None) {
        IdleOverlayState::Hot(overlay) => overlay,
        state @ (IdleOverlayState::None | IdleOverlayState::Deep(_)) => {
          slot.overlay = state;
          return Ok(());
        }
      }
    };
    match self.arena.store(&overlay) {
      Ok(deep) => {
        if let Some(slot) = self.set.get_mut(key).and_then(Option::as_mut) {
          slot.overlay = IdleOverlayState::Deep(deep);
        }
        self.mark_reclaim_dirty();
        Ok(())
      }
      Err(err) => {
        if let Some(slot) = self.set.get_mut(key).and_then(Option::as_mut) {
          slot.overlay = IdleOverlayState::Hot(overlay);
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
    let mut abort_key_li = Vec::new();
    let mut expire_key_li = Vec::new();
    for step in 0..budget {
      let key = self.key_li[(start + step) % total];
      let Some(slot) = self.set.get(key).and_then(Option::as_ref) else {
        continue;
      };
      if slot.abort.is_aborted() {
        abort_key_li.push(key);
      } else if slot.idle_deadline_ms != 0 && slot.idle_deadline_ms <= now_ms {
        expire_key_li.push(key);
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
    out.resumed_li.reserve(abort_key_li.len());
    out.expired_li.reserve(expire_key_li.len());
    for key in abort_key_li {
      out.absorb(self.resume_key(key, false));
    }
    for key in expire_key_li {
      out.absorb_expired(self.resume_key(key, false));
    }
    out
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
  /// never reads its diagnostic cannot pin the core.
  pub(crate) fn close_remaining(&mut self) -> Vec<u64> {
    let mut id_li = Vec::with_capacity(self.key_li.len());
    while let Some(key) = self.key_li.pop() {
      let Some(slot) = self.set.close(key).flatten() else {
        continue;
      };
      if let IdleOverlayState::Deep(deep) = &slot.overlay {
        self.arena.release(deep);
      }
      id_li.push(slot.id);
    }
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

  /// Resident bytes retained by every parked overlay.
  ///
  /// Tier 1 reports the exact encoded length; Tier 2A reports the cold payload
  /// page granule. Shared Tier 2A blocks are reused across many connections,
  /// so the real mapping count stays far below one VMA per connection.
  pub fn overlay_byte(&self) -> usize {
    self
      .key_li
      .iter()
      .filter_map(|key| self.set.get(*key).and_then(Option::as_ref))
      .map(IdleSlot::overlay_byte)
      .sum()
  }

  /// Releases empty slab and wake pages after a burst of disconnections.
  ///
  /// The final pass also unloads the 1 Hz hook, so a core whose last connection
  /// just disappeared stops waking once per second.
  pub fn reclaim_idle(&mut self) -> usize {
    let freed = self.set.reclaim_idle();
    self.arena.reclaim();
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
    let slot = self.set.get(key).and_then(Option::as_ref)?;
    let (id, slot_idx) = (slot.id, slot.slot_idx);
    self.remove_slot(slot_idx);
    let slot = self.set.close(key).flatten()?;
    if let IdleOverlayState::Deep(deep) = &slot.overlay {
      self.arena.release(deep);
    }
    Some(id)
  }

  /// Removes `slot_idx` from `key_li` and updates the swapped tail's `slot_idx`.
  fn remove_slot(&mut self, slot_idx: usize) {
    if let Some(moved) = swap_remove_slot(&mut self.key_li, slot_idx)
      && let Some(slot) = self.set.get_mut(moved).and_then(Option::as_mut)
    {
      slot.slot_idx = slot_idx;
    }
  }

  /// Unparks one connection and restores its dehydrated overlay, if any.
  fn resume_key(&mut self, key: IdleKey, hup: bool) -> IdleResume<S> {
    let Some(slot) = self.set.get(key).and_then(Option::as_ref) else {
      return IdleResume::default();
    };
    let (id, slot_idx) = (slot.id, slot.slot_idx);
    self.mark_reclaim_dirty();
    self.remove_slot(slot_idx);
    if hup {
      if let Some(slot) = self.set.close(key).flatten()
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
    let Some(slot) = slot else {
      return IdleResume::failed(id, Error::State("idle slot missing after unpark"));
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
