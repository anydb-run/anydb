//! Lock-free `AtomicU64` readiness bitmap and wait state shared by `Select` and `Multiplex`.
//!
//! Up to 64 channels use the inline `w0: AtomicU64` word with zero extra heap allocation;
//! registrations beyond 64 slots lazily install cache-padded 16-word (1024-bit) overflow
//! blocks indexed in O(1) without locking on producer hot notifications.

use core::{
  mem::size_of,
  ptr::{self, NonNull},
  sync::atomic::{AtomicBool, AtomicPtr, AtomicU8, AtomicU32, AtomicU64, AtomicUsize, Ordering},
  task::Waker,
  time::Duration,
};
use std::{sync::Arc, time::Instant};

use hio_queue::{Backoff, CachePad, barrier, park};
use parking_lot::Mutex;

#[cfg(feature = "spin-stats")]
use crate::spin_stat::{
  record_sel_arm_async, record_sel_cancel_async, record_sel_notify, record_sel_wake,
};
#[cfg(feature = "rt")]
use crate::ui_wake::{ChanUiGate, UiWakeHook};
use crate::{
  error::{RecvTimeoutErr, SelectError, TryRecvErr},
  wait::{WaitHandle, current_tid, replace_wait_handle},
};

const WAIT_IDLE: u8 = 0;
const WAIT_FUTEX: u8 = 1;
const WAIT_ASYNC: u8 = 2;

const INLINE_BIT_CNT: usize = 64;
const EXTRA_WORD_CNT: usize = 16;
const EXTRA_BLOCK_BIT_CNT: usize = EXTRA_WORD_CNT * 64;
const EXTRA_BLOCK_MAX: usize = 32;

/// Maximum number of receiver slots a `Select` or `Multiplex` can bind.
pub const SLOT_CAP: usize = INLINE_BIT_CNT + EXTRA_BLOCK_MAX * EXTRA_BLOCK_BIT_CNT;

/// Heap-allocated overflow bitmap block covering 1024 channels beyond slot 63.
struct ExtraBitmapBlock {
  word_li: [AtomicU64; EXTRA_WORD_CNT],
}

impl ExtraBitmapBlock {
  fn new_raw() -> NonNull<Self> {
    // SAFETY: `Box::into_raw` yields a non-null aligned pointer whose ownership
    // the block table's Drop later reconstructs.
    unsafe {
      NonNull::new_unchecked(Box::into_raw(Box::new(Self {
        word_li: [const { AtomicU64::new(0) }; EXTRA_WORD_CNT],
      })))
    }
  }
}

/// Lazily allocated directory of overflow bitmap blocks.
///
/// A selector that registers at most 64 channels never allocates it, so the
/// `SelState` value only pays one pointer for the overflow tier.
struct ExtraDir {
  blk_li: [AtomicPtr<ExtraBitmapBlock>; EXTRA_BLOCK_MAX],
}

impl ExtraDir {
  fn new_raw() -> NonNull<Self> {
    // SAFETY: `Box::into_raw` yields a non-null aligned pointer whose ownership
    // the directory's Drop later reconstructs.
    unsafe {
      NonNull::new_unchecked(Box::into_raw(Box::new(Self {
        blk_li: [const { AtomicPtr::new(ptr::null_mut()) }; EXTRA_BLOCK_MAX],
      })))
    }
  }
}

/// Shared lock-free readiness bitmap and hybrid waiter state for multi-channel dispatch.
pub struct SelState {
  /// First 64 readiness bits stored inline with dedicated cache-line padding.
  w0: CachePad<AtomicU64>,
  /// Overflow directory, allocated only once a slot at or above 64 is bound.
  extra_dir: AtomicPtr<ExtraDir>,
  /// Number of `u64` words currently tracked across `w0` and the overflow tier.
  word_cnt: AtomicUsize,
  /// Lock used only when growing the overflow directory or its blocks.
  grow_lock: Mutex<()>,
  /// Wait state byte (`WAIT_IDLE`, `WAIT_FUTEX`, `WAIT_ASYNC`).
  ///
  /// It shares the cold line with the waker mutex instead of taking a line of
  /// its own: only a parked or arming selector writes it.
  wait_kind: AtomicU8,
  /// Set by [`SelArmed::arm_all`] until its matching disarm.
  armed: AtomicBool,
  /// Futex park/wake word for blocking select/multiplex callers.
  futex: AtomicU32,
  /// Thread that armed the current wait, read by a waker to classify the wake.
  ///
  /// It is published before `wait_kind`, so a waker that observes a parked
  /// state also observes the thread that parked. A poller refreshes it on
  /// every arm, which is exactly when a migrated task adopts its new core.
  wait_tid: AtomicU64,
  /// Async waiter hook installed on `WAIT_ASYNC` (synchronized with `WAIT_ASYNC` transitions).
  waker: Mutex<Option<WaitHandle>>,
  /// Coalesced UI wake bridge presence flag and hook (`#[cfg(feature = "rt")]`).
  #[cfg(feature = "rt")]
  has_ui: AtomicBool,
  #[cfg(feature = "rt")]
  ui_hook: Mutex<Option<UiWakeHook>>,
}

// SAFETY: atomic readiness bitmap, `AtomicPtr` extra blocks installed before handle handoff,
// and `Mutex` guards allow concurrent `Send`/`Sync` access safely.
unsafe impl Send for SelState {}
// SAFETY: all cross-thread state uses atomic words/pointers and `parking_lot::Mutex`.
unsafe impl Sync for SelState {}

impl SelState {
  /// Creates an empty selector state with 0 extra bitmap allocations.
  pub fn new() -> Arc<Self> {
    Arc::new(Self {
      w0: CachePad::new(AtomicU64::new(0)),
      extra_dir: AtomicPtr::new(ptr::null_mut()),
      word_cnt: AtomicUsize::new(1),
      grow_lock: Mutex::new(()),
      wait_kind: AtomicU8::new(WAIT_IDLE),
      armed: AtomicBool::new(false),
      futex: AtomicU32::new(0),
      wait_tid: AtomicU64::new(0),
      waker: Mutex::new(None),
      #[cfg(feature = "rt")]
      has_ui: AtomicBool::new(false),
      #[cfg(feature = "rt")]
      ui_hook: Mutex::new(None),
    })
  }

  /// Rejects a slot index at or beyond [`SLOT_CAP`] before any bitmap growth.
  #[inline]
  pub(crate) const fn check_slot(slot_idx: usize) -> Result<(), SelectError> {
    if slot_idx < SLOT_CAP {
      Ok(())
    } else {
      Err(SelectError::Full)
    }
  }

  /// Ensures bitmap storage exists for an accepted `slot_idx`.
  pub(crate) fn ensure_slot(&self, slot_idx: usize) {
    let need_word_cnt = (slot_idx >> 6) + 1;
    let mut cur = self.word_cnt.load(Ordering::Acquire);
    while need_word_cnt > cur {
      match self.word_cnt.compare_exchange_weak(
        cur,
        need_word_cnt,
        Ordering::AcqRel,
        Ordering::Acquire,
      ) {
        Ok(_) => break,
        Err(next) => cur = next,
      }
    }
    if slot_idx < INLINE_BIT_CNT {
      return;
    }
    let rel = slot_idx - INLINE_BIT_CNT;
    let blk_idx = rel / EXTRA_BLOCK_BIT_CNT;
    // Every reachable entry checked `slot_idx < SLOT_CAP` first.
    debug_assert!(blk_idx < EXTRA_BLOCK_MAX);
    let dir = self.ensure_dir();
    // SAFETY: `dir` is a live directory owned by this state.
    let blk_slot = unsafe { &(*dir.as_ptr()).blk_li[blk_idx] };
    if blk_slot.load(Ordering::Acquire).is_null() {
      let _guard = self.grow_lock.lock();
      if blk_slot.load(Ordering::Acquire).is_null() {
        let fresh = ExtraBitmapBlock::new_raw();
        blk_slot.store(fresh.as_ptr(), Ordering::Release);
      }
    }
  }

  /// Returns the overflow directory, allocating it on first use.
  fn ensure_dir(&self) -> NonNull<ExtraDir> {
    let cur = self.extra_dir.load(Ordering::Acquire);
    if let Some(dir) = NonNull::new(cur) {
      return dir;
    }
    let _guard = self.grow_lock.lock();
    let cur = self.extra_dir.load(Ordering::Acquire);
    if let Some(dir) = NonNull::new(cur) {
      return dir;
    }
    let fresh = ExtraDir::new_raw();
    self.extra_dir.store(fresh.as_ptr(), Ordering::Release);
    fresh
  }

  #[inline]
  fn word_ref(&self, word_idx: usize) -> Option<&AtomicU64> {
    if word_idx == 0 {
      return Some(&self.w0.0);
    }
    let rel_word = word_idx - 1;
    let blk_idx = rel_word / EXTRA_WORD_CNT;
    let in_blk = rel_word % EXTRA_WORD_CNT;
    let dir = NonNull::new(self.extra_dir.load(Ordering::Acquire))?;
    // SAFETY: `dir` is a live directory owned by this state.
    let blk = unsafe { (*dir.as_ptr()).blk_li.get(blk_idx)? }.load(Ordering::Acquire);
    if blk.is_null() {
      None
    } else {
      // SAFETY: `blk` stays allocated and untouched cleanly until `Drop for SelState`.
      Some(unsafe { &(*blk).word_li[in_blk] })
    }
  }

  /// Current count of active 64-bit words across inline `w0` and allocated overflow blocks.
  #[inline]
  pub fn word_cnt(&self) -> usize {
    self.word_cnt.load(Ordering::Acquire)
  }

  /// Loads readiness word `word_idx` cleanly (`0` if unallocated).
  #[inline]
  pub fn load_word(&self, word_idx: usize) -> u64 {
    if word_idx == 0 {
      return self.w0.0.load(Ordering::Acquire);
    }
    self
      .word_ref(word_idx)
      .map_or(0, |w| w.load(Ordering::Acquire))
  }

  /// Scans set readiness bits starting at `start_idx` and wrapping cleanly without duplicates.
  #[inline]
  pub(crate) fn find_ready_from<R>(
    &self,
    start_idx: usize,
    mut on_slot: impl FnMut(usize) -> Option<R>,
  ) -> Option<R> {
    let word_cnt = self.word_cnt();
    if word_cnt == 1 {
      // Up to 64 channels live in the inline word: rotate it so the scan starts
      // at `start_idx` and wraps exactly once, with no per-word modulo.
      let start_bit = (start_idx & 63) as u32;
      let mut word = self.w0.0.load(Ordering::Acquire).rotate_right(start_bit);
      while word != 0 {
        let off = word.trailing_zeros() as usize;
        word &= word - 1;
        let idx = (start_bit as usize + off) & 63;
        if let Some(res) = on_slot(idx) {
          return Some(res);
        }
      }
      return None;
    }
    let start_word = (start_idx >> 6) % word_cnt;
    let start_bit = (start_idx & 63) as u32;
    let round_cnt = if start_bit == 0 {
      word_cnt
    } else {
      word_cnt + 1
    };

    for w_off in 0..round_cnt {
      let wi = (start_word + w_off) % word_cnt;
      let mut word = self.load_word(wi);
      if word == 0 {
        continue;
      }
      if start_bit > 0 {
        if w_off == 0 {
          word &= !((1u64 << start_bit) - 1);
        } else if w_off == word_cnt {
          word &= (1u64 << start_bit) - 1;
        }
      }
      while word != 0 {
        let tz = word.trailing_zeros() as usize;
        word &= word - 1;
        let idx = (wi << 6) + tz;
        if let Some(res) = on_slot(idx) {
          return Some(res);
        }
      }
    }
    None
  }

  /// Marks `slot_idx` ready (or closed) lock-free and wakes any parked waiter.
  #[inline]
  pub fn notify(&self, slot_idx: usize) {
    self.notify_sc(slot_idx, false);
  }

  /// Loads `wait_kind` using SC or light pairing after a synchronizing RMW publish.
  #[inline]
  fn probe_wait_kind_after_rmw(&self, sc: bool) -> u8 {
    if sc {
      barrier::sc_probe_after_rmw_u8(&self.wait_kind)
    } else {
      barrier::light_probe_after_rmw_u8(&self.wait_kind)
    }
  }

  /// Loads `wait_kind` using SC or light pairing matching the waiter's arm fence.
  #[inline]
  fn probe_wait_kind(&self, sc: bool) -> u8 {
    if sc {
      barrier::sc_probe_u8(&self.wait_kind)
    } else {
      barrier::light_probe_u8(&self.wait_kind)
    }
  }

  /// [`Self::notify`] for a bound channel, closing the bitmap-to-probe edge.
  ///
  /// The bitmap publish is an `AcqRel` read-modify-write: on x86 it is the same
  /// locked `or`, and on AArch64 `ldaddal` costs the same as `ldadda`, but it
  /// orders the bit before the `wait_kind` probe in `Self::wake_waiter`. That
  /// replaces the former per-notify `sc_fence`; `sc` only matters if the bitmap
  /// word is missing, where the fence is kept as a fallback. When `sc` is true
  /// on an all-SC selector, `Self::wake_waiter` pairs `sc_probe_u8` (`LDAR`)
  /// with `arm_async`/`wait_blocking`'s `sc_edge`.
  #[inline]
  pub fn notify_sc(&self, slot_idx: usize, sc: bool) {
    #[cfg(feature = "spin-stats")]
    record_sel_notify();
    let word_idx = slot_idx >> 6;
    let bit = 1u64 << (slot_idx & 63);
    if let Some(word) = self.word_ref(word_idx) {
      // Several senders share this word, so the readiness bit needs a
      // read-modify-write. `SeqCst` (`LOCK OR` on x86_64) publishes it and
      // closes the Dekker edge before `wake_waiter_after_rmw` probes `wait_kind`.
      word.fetch_or(bit, Ordering::SeqCst);
      self.wake_waiter_after_rmw(sc);
      return;
    }
    if sc {
      barrier::sc_edge();
    }
    self.wake_waiter(sc);
  }

  /// Marks `slot_idx` ready in the bitmap without triggering a waiter wake.
  #[inline]
  pub(crate) fn set_bit(&self, slot_idx: usize) {
    let word_idx = slot_idx >> 6;
    let bit = 1u64 << (slot_idx & 63);
    if let Some(word) = self.word_ref(word_idx) {
      word.fetch_or(bit, Ordering::AcqRel);
    }
  }

  /// Clears readiness bit for `slot_idx` (call only when slot confirmed empty).
  #[inline]
  pub fn clear_bit(&self, slot_idx: usize) {
    let word_idx = slot_idx >> 6;
    let bit = 1u64 << (slot_idx & 63);
    if let Some(word) = self.word_ref(word_idx) {
      word.fetch_and(!bit, Ordering::AcqRel);
    }
  }

  /// Clears every active readiness word before entering armed wait.
  #[inline]
  pub(crate) fn clear_all(&self) {
    self.w0.0.store(0, Ordering::Release);
    let cnt = self.word_cnt();
    for wi in 1..cnt {
      if let Some(word) = self.word_ref(wi) {
        word.store(0, Ordering::Release);
      }
    }
  }

  /// Returns `true` if any bit across active words is currently set.
  #[inline]
  pub fn any_ready(&self) -> bool {
    let cnt = self.word_cnt();
    for wi in 0..cnt {
      if self.load_word(wi) != 0 {
        return true;
      }
    }
    false
  }

  /// Returns `true` while a waiter is registered (`WAIT_FUTEX` or `WAIT_ASYNC`),
  /// selecting the SC probe when `sc` holds.
  #[inline]
  pub fn is_waiting_sc(&self, sc: bool) -> bool {
    // Pairs with `wait_blocking`/`arm_async`: an all-SC selector skips
    // `heavy_barrier` in favor of `sc_edge`, so `+rcpc` ARM64 needs `sc_probe_u8`
    // (`LDAR`) instead of `light_probe_u8` (`LDAPR`).
    self.probe_wait_kind(sc) != WAIT_IDLE
  }

  /// [`Self::is_waiting_sc`] specialization when a preceding RMW closed x86 StoreLoad.
  #[inline]
  pub fn is_waiting_after_rmw(&self, sc: bool) -> bool {
    self.probe_wait_kind_after_rmw(sc) != WAIT_IDLE
  }

  /// Returns `true` when the current wait was armed by the calling thread.
  ///
  /// A cross-thread selector wake must not claim a same-core handoff, while a
  /// producer task that wakes its own selector honestly can. The caller reads
  /// this before [`Self::notify_sc`] takes the wait state.
  #[inline]
  pub(crate) fn waiter_is_local(&self) -> bool {
    self.wait_tid.load(Ordering::Relaxed) == current_tid()
  }

  /// Marks this selector armed on its channels until the matching call.
  #[inline]
  pub fn set_armed(&self, armed: bool) {
    self.armed.store(armed, Ordering::Release);
  }

  /// Returns `true` while this selector is armed and still waiting.
  ///
  /// Once a wake takes the parked waker, later senders in the same burst have
  /// nothing to notify, so each registry may clear its armed bit and stay on
  /// the fast probe. The next park re-arms every registry.
  #[inline]
  pub fn is_armed(&self) -> bool {
    self.armed.load(Ordering::Acquire) && self.wait_kind.load(Ordering::Acquire) != WAIT_IDLE
  }

  /// Returns `true` while this selector intends to stay armed, whether or not
  /// its wait state is published yet.
  #[inline]
  pub fn intent_armed(&self) -> bool {
    self.armed.load(Ordering::Acquire)
  }

  #[inline]
  fn wake_waiter(&self, sc: bool) {
    #[cfg(feature = "spin-stats")]
    record_sel_wake();
    // Order the caller's readiness publish before this `wait_kind` probe, using
    // `sc_probe_u8` when the channel belongs to an SC end and `light_probe_u8`
    // otherwise so neither all-SC `+rcpc` nor asymmetric paths lose wakes.
    self.wake_waiter_kind(self.probe_wait_kind(sc));
  }

  /// Wakes an armed selector after the caller has already executed a `SeqCst` RMW.
  #[inline]
  fn wake_waiter_after_rmw(&self, sc: bool) {
    #[cfg(feature = "spin-stats")]
    record_sel_wake();
    self.wake_waiter_kind(self.probe_wait_kind_after_rmw(sc));
  }

  /// Dispatches the wake action for the observed waiter state `kind`.
  #[inline]
  fn wake_waiter_kind(&self, kind: u8) {
    match kind {
      WAIT_IDLE => {}
      WAIT_FUTEX => {
        self.futex.store(1, Ordering::Release);
        park::wake_all(&self.futex);
      }
      _ => {
        // Hold `self.waker` lock across state reset so we never clobber a newer `arm_async`.
        let w = {
          let mut guard = self.waker.lock();
          let taken = guard.take();
          if taken.is_some() {
            let _ = self.wait_kind.compare_exchange(
              WAIT_ASYNC,
              WAIT_IDLE,
              Ordering::AcqRel,
              Ordering::Relaxed,
            );
          }
          taken
        };
        if let Some(waker) = w {
          waker.wake();
        }
      }
    }
    #[cfg(feature = "rt")]
    if self.has_ui.load(Ordering::Acquire) {
      let adapter = self
        .ui_hook
        .lock()
        .as_ref()
        .and_then(UiWakeHook::try_take_wake);
      if let Some(a) = adapter {
        a.wake_ui();
      }
    }
  }

  /// Arms futex sleep on `WAIT_FUTEX`, then rechecks readiness.
  ///
  /// The `AcqRel` swap orders the published wait state before `recheck_fn` for
  /// the bitmap edge; the flush below still closes the channel-publish edge.
  ///
  /// A ready `recheck_fn` only skips the sleep; the caller re-probes its
  /// channels on the next round, so the outcome is not reported here.
  pub fn wait_blocking(
    &self,
    timeout: Option<Duration>,
    all_sc: bool,
    mut recheck_fn: impl FnMut() -> bool,
  ) {
    self.futex.store(0, Ordering::Release);
    self.wait_tid.store(current_tid(), Ordering::Relaxed);
    self.wait_kind.swap(WAIT_FUTEX, Ordering::AcqRel);
    if all_sc {
      barrier::sc_edge();
    } else {
      barrier::heavy_barrier();
    }
    if recheck_fn() {
      self.wait_kind.store(WAIT_IDLE, Ordering::Release);
      return;
    }
    match timeout {
      None => park::wait(&self.futex, 0),
      Some(dur) => {
        let _ = park::wait_timeout(&self.futex, 0, dur);
      }
    }
    self.wait_kind.store(WAIT_IDLE, Ordering::Release);
  }

  /// Installs async `waker` on `WAIT_ASYNC`, then rechecks readiness.
  ///
  /// The `AcqRel` swap publishes the wait state and orders it before
  /// `recheck_fn`, which closes the bitmap-to-probe edge together with the
  /// producer's `AcqRel` bitmap publish. `all_sc` still selects the flush for
  /// the channel-publish edge, which needs it until queues advertise a
  /// prefenced publish.
  pub fn arm_async(
    &self,
    waker: &Waker,
    all_sc: bool,
    mut recheck_fn: impl FnMut() -> bool,
  ) -> bool {
    #[cfg(feature = "spin-stats")]
    record_sel_arm_async();
    self.wait_tid.store(current_tid(), Ordering::Relaxed);
    let old = {
      let mut guard = self.waker.lock();
      let prev = replace_wait_handle(&mut guard, waker);
      self.wait_kind.swap(WAIT_ASYNC, Ordering::AcqRel);
      prev
    };
    drop(old);
    #[cfg(feature = "rt")]
    if self.has_ui.load(Ordering::Acquire)
      && let Some(hook) = self.ui_hook.lock().as_ref()
    {
      hook.arm();
    }
    if all_sc {
      barrier::sc_edge();
    } else {
      barrier::heavy_barrier();
    }
    if recheck_fn() {
      return self.disarm_async();
    }
    false
  }

  /// Clears async wait registration when select future completes or drops,
  /// returning `true` when this call cancelled an unfired waker.
  pub fn disarm_async(&self) -> bool {
    #[cfg(feature = "spin-stats")]
    record_sel_cancel_async();
    let old = {
      let mut guard = self.waker.lock();
      let _ =
        self
          .wait_kind
          .compare_exchange(WAIT_ASYNC, WAIT_IDLE, Ordering::AcqRel, Ordering::Relaxed);
      guard.take()
    };
    let cancelled = old.is_some();
    drop(old);
    #[cfg(feature = "rt")]
    if self.has_ui.load(Ordering::Acquire)
      && let Some(hook) = self.ui_hook.lock().as_ref()
    {
      hook.reset_idle();
    }
    cancelled
  }

  /// Binds a UI wake hook onto this selector (`#[cfg(feature = "rt")]`).
  #[cfg(feature = "rt")]
  pub fn bind_ui<A: hio_trait::UiWakeAdapter + 'static>(&self, adapter: A) -> Arc<ChanUiGate> {
    let (hook, gate) = UiWakeHook::new(adapter);
    *self.ui_hook.lock() = Some(hook);
    self.has_ui.store(true, Ordering::Release);
    gate
  }
}

impl Drop for SelState {
  fn drop(&mut self) {
    let dir = *self.extra_dir.get_mut();
    if dir.is_null() {
      return;
    }
    // SAFETY: the directory was allocated by `ensure_dir` and no other handle
    // remains once `&mut self` exists.
    let dir = unsafe { Box::from_raw(dir) };
    for ptr in &dir.blk_li {
      let raw = ptr.load(Ordering::Relaxed);
      if !raw.is_null() {
        // SAFETY: uniquely allocated via `Box::into_raw` and no other handle remains.
        drop(unsafe { Box::from_raw(raw) });
      }
    }
  }
}

/// Drop guard ensuring cancelled `select_async` / `recv_async` futures disarm stale `SelState` hooks.
pub(crate) struct SelAsyncGuard {
  state: Arc<SelState>,
}

impl SelAsyncGuard {
  #[inline]
  pub(crate) fn new(state: Arc<SelState>) -> Self {
    Self { state }
  }
}

impl Drop for SelAsyncGuard {
  fn drop(&mut self) {
    self.state.disarm_async();
  }
}

/// A waiter that can mark every bound channel as about to sleep, see [`crate::wait::WaitReg::arm_sel`].
pub(crate) trait SelArmed {
  /// Arms (`armed`) or disarms every channel this waiter polls.
  fn arm_all(&mut self, armed: bool);
}

/// Blocking wait loop of the bitmap selector.
///
/// The selector probes the shared [`SelState`] bitmap and parks through the
/// same futex edge, so the pre-park spin, deadline arithmetic and arm/disarm
/// sequence live here instead of inside the selector.
pub(crate) trait SelBlock<'a>: SelArmed {
  /// Token produced by a successful probe.
  type Tok;

  /// Shared readiness bitmap and wait state.
  fn state_arc(&self) -> &Arc<SelState>;

  /// Non-blocking probe used by the pre-park spin.
  fn try_fast_tok(&mut self) -> Option<Self::Tok>;

  /// Non-blocking probe that distinguishes `Empty` from `Closed`.
  fn try_once_tok(&mut self) -> Result<Self::Tok, TryRecvErr>;

  /// Rechecks readiness after the park fence.
  fn recheck_ready(&mut self) -> bool;

  /// Whether every attached channel end uses the SC wake protocol.
  fn sc_all(&self) -> bool;

  /// Blocks until a slot is ready, every slot closes, or `deadline` passes.
  fn block_deadline(&mut self, deadline: Option<Instant>) -> Result<Self::Tok, RecvTimeoutErr> {
    if let Some(tok) = self.try_fast_tok() {
      return Ok(tok);
    }
    // Every probe must also sweep the slots: an unarmed selector has no
    // readiness bits to go by, so the spin below would never see arrivals.
    let mut backoff = Backoff::for_selector_wait();
    loop {
      if let Some(tok) = self.try_fast_tok() {
        return Ok(tok);
      }
      if backoff.is_done() {
        break;
      }
      backoff.snooze();
    }

    let state = Arc::clone(self.state_arc());
    let mut armed = false;
    let res = loop {
      match self.try_once_tok() {
        Ok(tok) => break Ok(tok),
        Err(TryRecvErr::Closed) => break Err(RecvTimeoutErr::Closed),
        Err(TryRecvErr::Empty) => {}
      }
      let rem = match deadline {
        None => None,
        Some(dl) => {
          let now = Instant::now();
          if now >= dl {
            break Err(RecvTimeoutErr::Timeout);
          }
          Some(dl - now)
        }
      };
      let all_sc = self.sc_all();
      self.arm_all(true);
      armed = true;
      state.wait_blocking(rem, all_sc, || self.recheck_ready());
    };
    if armed {
      self.arm_all(false);
    }
    res
  }
}

mod handle;
pub(crate) use handle::SelArmedGuard;
pub use handle::SelHandle;

const _: () = assert!(size_of::<SelState>() <= 256);
