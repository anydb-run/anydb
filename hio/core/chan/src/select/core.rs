//! Selector main structure and its probe, claim and settle steps.

use core::{
  marker::PhantomData,
  mem::MaybeUninit,
  num::NonZero,
  ptr::{self, NonNull},
  time::Duration,
};
use std::{sync::Arc, time::Instant};

use fastrand::Rng;

use super::{
  mode::SelectMode,
  slot::{HintPlan, SLOT_ACTIVE, SLOT_FLAG_MASK, SLOT_SC, SelSlot, SelVtable, SweepCfg, vtable_of},
  token::{SelectRx, SelectToken},
};
#[cfg(feature = "spin-stats")]
use crate::spin_stat::{
  record_sel_arm, record_sel_hint_probe, record_sel_hint_win, record_sel_into_fast,
  record_sel_into_try, record_sel_miss, record_sel_poll, record_sel_probe, record_sel_settle,
  record_sel_sweep, record_sel_win,
};
use crate::{
  error::{RecvErr, RecvTimeoutErr, SelectError, TryRecvErr},
  sel_state::{SelArmed, SelBlock, SelHandle, SelState},
  shared::deadline_after,
};

/// Lock-free O(1) readiness-bitmap multi-channel selector supporting blocking and async waiting.
///
/// A selector and the receivers it borrows belong to one thread: it probes and
/// claims in place, and some of those queues are single-consumer, so moving it
/// away while the registering thread still uses a receiver would run two
/// consumers at once. It is therefore deliberately `!Send`.
///
/// ```compile_fail,E0277
/// let (tx, rx) = hio_chan::spsc::bounded_block::<u32>(4);
/// tx.send(1).expect("send");
/// let mut sel = hio_chan::Select::new(hio_chan::SelectMode::Rr);
/// sel.add(&rx);
/// std::thread::scope(|s| {
///   s.spawn(move || {
///     let _ = sel.try_select();
///   });
/// });
/// ```
pub struct Select<'a> {
  pub(super) state: Arc<SelState>,
  slot_li: Vec<SelSlot<'a>>,
  /// Slot indices a later `add` may reuse, so registration is O(1).
  free_li: Vec<usize>,
  /// Number of live slots, so no probe scans the whole vector.
  live_cnt: usize,
  /// Number of live slots whose channel end uses the SC wake protocol.
  ///
  /// Written on `add`/`remove`, so the hot `sc_all` check is a counter compare
  /// instead of an O(slots) rescan on every park.
  sc_cnt: usize,
  mode: SelectMode,
  cursor: usize,
  /// Slot that won the previous sweep, or `usize::MAX` before the first win.
  hint: usize,
  /// Consecutive sweeps `hint` won without probing the rest of the rotation.
  skew: u8,
  rng: fastrand::Rng,
  /// Set between [`SelArmed::arm_all`] calls, while senders mark the bitmap.
  armed: bool,
  /// Operation table shared by every active slot, when they all have one type.
  ///
  /// `Some` lets the polling sweep run as one monomorphized call; `None` takes
  /// the per-slot operation-table path for mixed receiver types.
  homo_vtable: Option<&'static SelVtable>,
}

impl Default for Select<'_> {
  #[inline]
  fn default() -> Self {
    Self::new(SelectMode::Rr)
  }
}

impl<'a> Select<'a> {
  /// Creates an empty selector configured with `mode`.
  pub fn new(mode: SelectMode) -> Self {
    Self {
      state: SelState::new(),
      slot_li: Vec::new(),
      free_li: Vec::new(),
      live_cnt: 0,
      sc_cnt: 0,
      mode,
      cursor: 0,
      hint: usize::MAX,
      skew: 0,
      rng: Rng::new(),
      armed: false,
      homo_vtable: None,
    }
  }

  /// Returns the readiness bitmap and wait state shared by every bound channel.
  ///
  /// `Select` is `!Send`, so a caller on another thread needs this `Arc` to
  /// watch [`SelState::is_waiting_sc`] and learn when the selector parked.
  #[inline]
  pub fn state(&self) -> &Arc<SelState> {
    &self.state
  }

  /// Registers `rx` with this selector, returning its assigned `slot_idx`.
  ///
  /// One channel kernel occupies at most one slot per selector, and a
  /// single-waiter (SPSC/MPSC) receiver can be bound to only one selector at a
  /// time. Multi-waiter (MPMC) receivers may be shared by several selectors.
  ///
  /// # Errors
  ///
  /// Returns [`SelectError::AlreadySelected`] when `rx` is already registered
  /// in this selector or a single-waiter receiver is already bound to another
  /// selector, and [`SelectError::Full`] once the selector holds
  /// [`SLOT_CAP`](crate::sel_state::SLOT_CAP) receivers. A rejected add leaves
  /// both the existing registrations and this selector's bitmap untouched.
  pub fn add<R: SelectRx + 'a>(&mut self, rx: &'a R) -> Result<usize, SelectError> {
    let slot_idx = if let Some(&idx) = self.free_li.last() {
      idx
    } else {
      self.slot_li.len()
    };
    SelState::check_slot(slot_idx)?;
    let reuse_pos = self.free_li.pop();
    // Bind before growing the bitmap: the wait registry is the single source of
    // truth for duplicate registration, so a rejected add never touches
    // `word_cnt` or allocates an empty overflow block.
    let handle = SelHandle::new_unregistered(Arc::clone(&self.state), slot_idx);
    let sc = match rx.bind_sel(handle) {
      Ok(sc) => sc,
      Err(err) => {
        if let Some(pos) = reuse_pos {
          self.free_li.push(pos);
        }
        return Err(err);
      }
    };
    self.state.ensure_slot(slot_idx);

    // The receiver is an aligned channel handle, so its low bits are free for
    // the slot flags.
    let ptr = NonNull::from(rx).cast::<()>();
    // The sealed `SelectRx` types are channel handles, so their alignment
    // always leaves the flag bits free.
    debug_assert!(
      ptr.addr().get() & SLOT_FLAG_MASK == 0,
      "a selectable receiver must be at least eight-byte aligned"
    );
    let active = SLOT_ACTIVE | if sc { SLOT_SC } else { 0 };
    let vtable = vtable_of::<R>();
    let tagged_addr = if let Some(addr) = NonZero::new(ptr.addr().get() | active) {
      addr
    } else {
      ptr.addr()
    };
    let entry = SelSlot {
      rx_ptr: ptr.with_addr(tagged_addr),
      rx_addr: rx.select_addr(),
      vtable,
      _life: PhantomData,
    };
    if let Some(pos) = reuse_pos {
      self.slot_li[pos] = entry;
    } else {
      self.slot_li.push(entry);
    }
    // Registration stays O(1): the table is homogeneous only while the first
    // active slot and every later one share one receiver type, so a new slot
    // can only keep it or clear it. Removal rescans, because dropping the odd
    // type out can restore homogeneity.
    let first_active = self.live_cnt == 0;
    self.live_cnt += 1;
    if sc {
      self.sc_cnt += 1;
    }
    self.homo_vtable = if first_active {
      Some(vtable)
    } else {
      match self.homo_vtable {
        Some(v) if ptr::eq(v, vtable) => Some(v),
        _ => None,
      }
    };
    Ok(slot_idx)
  }

  /// Recomputes the shared operation table of the active slots.
  ///
  /// Removal is cold and can restore homogeneity by dropping the odd receiver
  /// type, so an O(slots) scan here keeps the per-item sweep a single
  /// monomorphized call whenever every active slot has one receiver type.
  fn recompute_homo(&mut self) {
    let mut shared: Option<&'static SelVtable> = None;
    for slot in &self.slot_li {
      if !slot.active() {
        continue;
      }
      match shared {
        None => shared = Some(slot.vtable),
        Some(v) if ptr::eq(v, slot.vtable) => {}
        Some(_) => {
          self.homo_vtable = None;
          return;
        }
      }
    }
    self.homo_vtable = shared;
  }

  /// Returns `true` while every live slot's channel end uses the SC wake protocol.
  ///
  /// Selecting the `arm_async` closing edge: all-SC selects pair with each
  /// producer's `sc_fence`; any non-SC channel falls back to the process-wide
  /// flush that its fence-free producer probe requires.
  pub(super) fn sc_all(&self) -> bool {
    self.sc_cnt == self.live_cnt
  }

  /// Detaches and removes the channel at `slot_idx`; returns `false` if already inactive.
  ///
  /// A receiver occupies at most one slot in a selector, so unbinding by
  /// receiver cannot detach any other live slot.
  pub fn remove(&mut self, slot_idx: usize) -> bool {
    let Some(slot) = self.slot_li.get_mut(slot_idx) else {
      return false;
    };
    if !slot.active() {
      return false;
    }
    let state_ptr = Arc::as_ptr(&self.state);
    // SAFETY: the receiver stays borrowed for `'a`.
    unsafe { (slot.vtable.unbind)(slot.ptr(), state_ptr) };
    self.state.clear_bit(slot_idx);
    if slot.sc() {
      self.sc_cnt -= 1;
    }
    slot.set_active(false);
    slot.set_closed(false);
    if self.hint == slot_idx {
      self.hint = usize::MAX;
      self.skew = 0;
    }
    self.free_li.push(slot_idx);
    self.live_cnt -= 1;
    self.recompute_homo();
    true
  }

  /// Number of currently active (non-removed) registered channels.
  #[inline]
  pub fn active_cnt(&self) -> usize {
    self.live_cnt
  }

  #[inline]
  fn next_seed_idx(&mut self, total: usize) -> usize {
    match self.mode {
      SelectMode::Bias => 0,
      // `cursor` is the slot after the last win, which may equal `total`.
      SelectMode::Rr if self.cursor < total => self.cursor,
      SelectMode::Rr => 0,
      SelectMode::Rand => self.rand_seed_idx(total),
    }
  }

  /// Random rotation seed, inlined with a mask fast path for power-of-two widths.
  ///
  /// `total` must be non-zero: the only caller passes `slot_li.len()`, which is
  /// at least `live_cnt > 0` on every selection path.
  #[inline(always)]
  fn rand_seed_idx(&mut self, total: usize) -> usize {
    if total.is_power_of_two() {
      (self.rng.u64(..) as usize) & (total - 1)
    } else {
      self.rng.usize(..total)
    }
  }

  #[inline]
  fn probe_slot_fast(
    state: &SelState,
    slot_li: &mut [SelSlot<'a>],
    cursor: &mut usize,
    idx: usize,
    _start_idx: usize,
    out: *mut SelectToken<'a>,
  ) -> bool {
    let Some(slot) = slot_li.get(idx) else {
      return false;
    };
    if !slot.active() || slot.closed() {
      state.clear_bit(idx);
      return false;
    }
    // Clear the readiness bit *before* probing: a sender that pushes afterwards
    // re-sets the bit, so this sweep can never wipe a later wake, while a bit
    // left over from an earlier round cannot fake readiness.
    state.clear_bit(idx);
    #[cfg(feature = "spin-stats")]
    record_sel_probe(1);
    // SAFETY: `out` is writable and the receiver stays borrowed for `'a`.
    if unsafe { slot.probe(idx, out) } {
      #[cfg(feature = "spin-stats")]
      record_sel_win(idx, _start_idx);
      *cursor = idx.wrapping_add(1);
      return true;
    }
    // Second probe: a sender may publish between the clear above and the first
    // probe, and a peer consumer may then steal that item. Re-probing keeps
    // such an edge from waiting for the next arm round before the slot is
    // reported empty.
    #[cfg(feature = "spin-stats")]
    record_sel_probe(1);
    // SAFETY: same contract as the probe above.
    if unsafe { slot.probe(idx, out) } {
      #[cfg(feature = "spin-stats")]
      record_sel_win(idx, _start_idx);
      *cursor = idx.wrapping_add(1);
      return true;
    }
    // SAFETY: the receiver stays borrowed for `'a`.
    if unsafe { (slot.vtable.is_closed)(slot.ptr()) } {
      // Reborrow mutably only after the shared probe borrow has ended.
      if let Some(slot) = slot_li.get_mut(idx) {
        slot.set_closed(true);
      }
    }
    false
  }

  /// Bitmap-driven probe over set readiness bits, starting the scan at `start_idx`.
  ///
  /// Cold: only a selector that parked has marked readiness bits, and the
  /// per-item polling sweep never arms.
  #[cold]
  #[inline(never)]
  fn try_select_from(&mut self, start_idx: usize, out: *mut SelectToken<'a>) -> bool {
    let state = &self.state;
    let slot_li = &mut self.slot_li;
    let cursor = &mut self.cursor;
    state
      .find_ready_from(start_idx, |idx| {
        Self::probe_slot_fast(state, slot_li, cursor, idx, start_idx, out).then_some(())
      })
      .is_some()
  }

  /// Checks after a park fence whether any registered channel has buffered data or closed.
  pub(super) fn has_ready_post_barrier(&mut self) -> bool {
    let any = self.state.any_ready();
    if any {
      return true;
    }
    for (idx, slot) in self.slot_li.iter().enumerate() {
      if slot.active() && !slot.closed() {
        // SAFETY: the receiver stays borrowed for `'a`.
        let ready = unsafe { (slot.vtable.may_be_ready)(slot.ptr()) };
        if ready {
          self.state.set_bit(idx);
          return true;
        }
      }
    }
    false
  }

  /// One claim attempt per open slot from `start_idx`, touching no producer-owned line.
  ///
  /// An empty slot costs a load of its head slot stamp only: probing the
  /// sender count or the queue length would pull a line the producer writes on
  /// every push, which stalls the sweep on multi-cluster chips.
  ///
  /// While one channel is the only one with data, the rotation start is always
  /// the slot just past the winner, so a strict sweep spends `total - 1` claim
  /// attempts on empty slots before it reaches the winner again. The sweep
  /// therefore retries the previous winner first, at most `SKEW_MAX` times in
  /// a row; after that the rotation is forced, so no ready slot waits longer
  /// than `SKEW_MAX + 2` sweeps.
  #[inline]
  fn claim_sweep(&mut self, start_idx: usize, out: *mut SelectToken<'a>) -> bool {
    self.claim_sweep_after(start_idx, false, out)
  }

  /// [`Self::claim_sweep`] for a caller that already probed `hint`.
  #[inline]
  fn claim_sweep_after(
    &mut self,
    start_idx: usize,
    hint_probed: bool,
    out: *mut SelectToken<'a>,
  ) -> bool {
    #[cfg(feature = "spin-stats")]
    record_sel_sweep();
    if let Some(vtable) = self.homo_vtable {
      return self.claim_sweep_homo(vtable, start_idx, hint_probed, out);
    }
    let total = self.slot_li.len();
    let hint = self.hint;
    let plan = HintPlan::new(
      self.skew,
      self.mode.skew_cap(),
      hint,
      total,
      start_idx,
      hint_probed,
    );
    if plan.probe && self.probe_slot(hint, start_idx, out) {
      self.skew = plan.win_skew;
      return true;
    }
    for off in 0..total {
      // `start_idx + off` stays below `2 * total`, so a compare wraps it.
      let idx = start_idx + off;
      let idx = if idx >= total { idx - total } else { idx };
      if plan.skip && idx == hint {
        continue;
      }
      if self.probe_slot(idx, start_idx, out) {
        self.skew = 0;
        return true;
      }
    }
    self.skew = plan.miss_skew;
    #[cfg(feature = "spin-stats")]
    record_sel_miss();
    false
  }

  /// Runs a whole polling sweep through one monomorphized vtable call.
  ///
  /// A forced rotation probes every other slot; doing that per slot through the
  /// operation table pays an indirect call per empty queue. With one receiver
  /// type the sweep loops inside the monomorphized callee instead, so only the
  /// sweep entry itself is indirect.
  #[inline]
  fn claim_sweep_homo(
    &mut self,
    vtable: &'static SelVtable,
    start_idx: usize,
    hint_probed: bool,
    out: *mut SelectToken<'a>,
  ) -> bool {
    let total = self.slot_li.len();
    // SAFETY: `homo_vtable` is only `Some` while every active slot holds the
    // same `R`, so every active slot pointer is castable to that `R`; receivers
    // stay borrowed for `'a` and `out` is writable.
    let win = unsafe {
      (vtable.sweep)(
        SweepCfg {
          slot_li: self.slot_li.as_ptr().cast::<SelSlot<'static>>(),
          total,
          start_idx,
          hint: self.hint,
          skew: self.skew,
          skew_max: self.mode.skew_cap(),
          hint_probed,
        },
        ptr::addr_of_mut!((*out).raw.raw),
      )
    };
    self.skew = win.skew;
    if win.idx == usize::MAX {
      return false;
    }
    let idx = win.idx;
    // SAFETY: the sweep just wrote the raw token for this slot; the remaining
    // token fields follow the slot and `out` is writable.
    unsafe { self.slot_li[idx].finish(idx, out) };
    self.cursor = idx.wrapping_add(1);
    self.hint = idx;
    true
  }

  /// One claim attempt on slot `idx`, advancing the rotation and the hint on a win.
  #[inline]
  fn probe_slot(&mut self, idx: usize, _start_idx: usize, out: *mut SelectToken<'a>) -> bool {
    let Some(slot) = self.slot_li.get(idx) else {
      return false;
    };
    if !slot.active() || slot.closed() {
      return false;
    }
    #[cfg(feature = "spin-stats")]
    record_sel_probe(1);
    // SAFETY: `out` is writable and the receiver stays borrowed for `'a`.
    if !unsafe { slot.probe(idx, out) } {
      return false;
    }
    #[cfg(feature = "spin-stats")]
    record_sel_win(idx, _start_idx);
    self.cursor = idx.wrapping_add(1);
    self.hint = idx;
    true
  }

  /// Latches every closed slot, `true` while at least one slot stays open.
  #[cold]
  #[inline(never)]
  pub(super) fn settle_closed(&mut self) -> bool {
    #[cfg(feature = "spin-stats")]
    record_sel_settle();
    let mut any_open = false;
    for slot in &mut self.slot_li {
      if !slot.active() || slot.closed() {
        continue;
      }
      // SAFETY: the receiver stays borrowed for `'a`.
      if unsafe { (slot.vtable.is_closed)(slot.ptr()) } {
        slot.set_closed(true);
      } else {
        any_open = true;
      }
    }
    any_open
  }

  /// Polling probe that writes a winning token into `out` without an
  /// intermediate copy, so the hot sweep returns only a flag.
  #[inline]
  pub(super) fn try_select_into(&mut self, out: *mut SelectToken<'a>) -> bool {
    #[cfg(feature = "spin-stats")]
    record_sel_poll();
    if self.live_cnt == 0 {
      return false;
    }
    let start_idx = self.next_seed_idx(self.slot_li.len());
    if self.armed && self.try_select_from(start_idx, out) {
      return true;
    }
    if let Some(vtable) = self.homo_vtable {
      // Same probe the sweep would run first, taken here so the common case
      // (the previous winner still has data) never enters the callee, builds
      // `SweepCfg` or copies a `SweepWin` back. One receiver type means the
      // slot pointer is castable to that type for the table's probe.
      let total = self.slot_li.len();
      let hint = self.hint;
      let plan = HintPlan::new(
        self.skew,
        self.mode.skew_cap(),
        hint,
        total,
        start_idx,
        false,
      );
      if plan.probe {
        let slot = &self.slot_li[hint];
        if slot.active() && !slot.closed() {
          #[cfg(feature = "spin-stats")]
          {
            record_sel_hint_probe();
            record_sel_probe(1);
          }
          // SAFETY: `homo_vtable` is only `Some` while every active slot holds
          // the table's receiver type and `out` is writable.
          if unsafe { (vtable.try_sel)(slot.ptr(), ptr::addr_of_mut!((*out).raw.raw)) } {
            #[cfg(feature = "spin-stats")]
            {
              record_sel_hint_win();
              record_sel_win(hint, start_idx);
            }
            self.skew = plan.win_skew;
            self.cursor = hint.wrapping_add(1);
            self.hint = hint;
            // SAFETY: the probe reported a win, so the slot owns a live claim.
            unsafe { self.slot_li[hint].finish(hint, out) };
            return true;
          }
        }
        // The previous winner is empty: retire its skew and let the sweep start
        // the rotation without probing it a second time.
        self.skew = plan.miss_skew;
        return self.claim_sweep_after(start_idx, true, out);
      }
    }
    self.claim_sweep(start_idx, out)
  }

  #[inline]
  fn try_select_fast(&mut self) -> Option<SelectToken<'a>> {
    let mut out = MaybeUninit::<SelectToken<'a>>::uninit();
    #[cfg(feature = "spin-stats")]
    record_sel_into_fast();
    if self.try_select_into(out.as_mut_ptr()) {
      // SAFETY: a successful probe initialized every field.
      Some(unsafe { out.assume_init() })
    } else {
      None
    }
  }

  /// Non-blocking probe: readiness bitmap, then one claim attempt per open slot
  /// from the mode's start index.
  ///
  /// Senders mark the bitmap only while this selector is armed, so a polling
  /// selector usually meets buffered items that carry no readiness bit. Only a
  /// full miss settles which slots closed.
  #[inline]
  pub fn try_select(&mut self) -> Result<SelectToken<'a>, TryRecvErr> {
    let mut out = MaybeUninit::<SelectToken<'a>>::uninit();
    #[cfg(feature = "spin-stats")]
    record_sel_into_try();
    if self.try_select_into(out.as_mut_ptr()) {
      // SAFETY: a successful probe initialized every field.
      return Ok(unsafe { out.assume_init() });
    }
    if self.settle_closed() {
      Err(TryRecvErr::Empty)
    } else {
      Err(TryRecvErr::Closed)
    }
  }

  /// Blocks until at least one registered channel has an item or all registered channels close.
  #[inline]
  pub fn select(&mut self) -> Result<SelectToken<'a>, RecvErr> {
    if let Some(tok) = self.try_select_fast() {
      return Ok(tok);
    }
    match self.select_deadline(None) {
      Ok(tok) => Ok(tok),
      Err(RecvTimeoutErr::Closed | RecvTimeoutErr::Timeout) => Err(RecvErr::Closed),
    }
  }

  /// Blocks for at most `dur` waiting for any registered channel to become ready.
  pub fn select_timeout(&mut self, dur: Duration) -> Result<SelectToken<'a>, RecvTimeoutErr> {
    self.select_deadline(Some(deadline_after(Instant::now(), dur)))
  }

  fn select_deadline(
    &mut self,
    deadline: Option<Instant>,
  ) -> Result<SelectToken<'a>, RecvTimeoutErr> {
    self.block_deadline(deadline)
  }
}

impl<'a> SelBlock<'a> for Select<'a> {
  type Tok = SelectToken<'a>;

  #[inline]
  fn state_arc(&self) -> &Arc<SelState> {
    &self.state
  }

  #[inline]
  fn try_fast_tok(&mut self) -> Option<Self::Tok> {
    self.try_select_fast()
  }

  #[inline]
  fn try_once_tok(&mut self) -> Result<Self::Tok, TryRecvErr> {
    self.try_select()
  }

  #[inline]
  fn recheck_ready(&mut self) -> bool {
    self.has_ready_post_barrier()
  }

  #[inline]
  fn sc_all(&self) -> bool {
    Self::sc_all(self)
  }
}

impl SelArmed for Select<'_> {
  /// Senders pay nothing for a bound selector until it is armed, so callers
  /// arm right before sleeping and disarm as soon as they poll again.
  fn arm_all(&mut self, armed: bool) {
    #[cfg(feature = "spin-stats")]
    record_sel_arm();
    // A wake clears the per-registry armed bit so later senders in the same
    // burst stay on the fast path. Re-arming must therefore restore every
    // registry even when the local flag already reads armed; only a redundant
    // disarm can be skipped.
    if !armed && !self.armed {
      return;
    }
    if armed && !self.armed {
      self.state.clear_all();
    }
    self.armed = armed;
    // Published first: every registry derives its armed flag from it.
    self.state.set_armed(armed);
    for slot in &self.slot_li {
      // A closed slot never receives again, so only disarming reaches it.
      if slot.active() && (!armed || !slot.closed()) {
        // SAFETY: the receiver stays borrowed for `'a`.
        unsafe { (slot.vtable.set_armed)(slot.ptr(), armed) };
      }
    }
  }
}

impl Drop for Select<'_> {
  fn drop(&mut self) {
    let state_ptr = Arc::as_ptr(&self.state);
    for slot in &self.slot_li {
      if slot.active() {
        // SAFETY: the receiver stays borrowed throughout `Select<'a>`.
        unsafe { (slot.vtable.unbind)(slot.ptr(), state_ptr) };
      }
    }
    self.state.disarm_async();
  }
}
