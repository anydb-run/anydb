//! Deadline timespec table behind the linked-timeout entries.
//!
//! A linked `IORING_OP_LINK_TIMEOUT` entry names its timespec by address, so the
//! driver owns every timespec until the kernel reports the entry back; a future
//! that is dropped or cancelled then never frees memory the kernel still polls.
//! Each slot is named by a tag above [`UDATA_LINK_BASE`], which lets the
//! completion pass resolve one back to its slot in constant time.
//!
//! An expiry is reported on the deadline entry (`-ETIME`) while the request it
//! cancelled completes separately (`-ECANCELED`), so the table records the
//! expiry as a pending state. That state keeps its slot reserved until the
//! request consumes the record: handing the tag to a new deadline earlier would
//! let the stale record relabel an unrelated cancellation as a timeout.
//!
//! A tag names a slot index, which a later allocation reuses, so every slot also
//! carries a generation. A request future that outlives its slot keeps the
//! generation it was handed and every call it makes names the full [`LinkTag`];
//! once the slot belongs to a newer allocation, its stale tag, expiry lookup and
//! abandonment all become no-ops instead of disturbing the new owner.
//!
//! A request future that is dropped before its completion leaves no consumer for
//! that report, so it hands the tag back through [`LinkTs::abandon`]: a record
//! that already landed is consumed there, and the completion of a deadline still
//! in the kernel releases the slot instead of recording an expiry.

use core::{
  ops::{Deref, DerefMut},
  time::Duration,
};

use hio_posix::time::MAX_KTIME_SEC;

use crate::{uring::abi, wake::UDATA_LINK_BASE};

/// One reservation of a deadline slot.
///
/// `tag` names the slot index and travels back in the kernel completion, while
/// `r#gen` identifies the allocation that owns the slot. A future holds the pair
/// for the whole life of its request, so a slot that returned to the free list
/// and was handed out again cannot be mistaken for the one the future still
/// believes it owns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LinkTag {
  /// Slot tag above [`UDATA_LINK_BASE`] reported back in the completion.
  pub(crate) tag: u64,
  /// Generation of the allocation that owns the slot.
  pub(crate) r#gen: u64,
}

/// Lifecycle of one deadline slot.
///
/// The state lives beside the generation so every operation resolves the slot
/// index and advances or observes its state in constant time, without a pending
/// record list to scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TsState {
  /// The slot is on a free list.
  Free,
  /// The slot was handed to a linked timeout entry the kernel may still hold.
  Armed,
  /// The kernel reported an expiry no request has consumed yet.
  Fired,
  /// The requesting future is gone while the kernel still owes the entry.
  Abandoned,
  /// A timeout update owns this timespec until its completion lands.
  Update,
}

/// Deadline slots handed to linked timeout entries, plus their bookkeeping.
pub(crate) struct LinkTs {
  /// Preallocated timespecs the kernel may hold an address of.
  slot_li: Vec<abi::KernelTimespec>,
  /// Lifecycle state of every slot, indexed by tag offset.
  state_li: Vec<TsState>,
  /// Generation of the allocation owning each slot, indexed by tag offset.
  ///
  /// Zero while no allocation used the slot yet; every hand-out steps it so a
  /// released tag never matches the generation its previous owner holds.
  gen_li: Vec<u64>,
  /// Unused slots of the preallocated table.
  free_li: Vec<u32>,
  /// Deadlines above the preallocated table, boxed so the address the kernel
  /// holds stays stable while the table itself grows.
  ///
  /// A reused overflow slot keeps its allocation and only overwrites the value,
  /// so a burst of deadlines never churns the allocator.
  extra_li: Vec<TsBox>,
  /// Unused overflow slots.
  extra_free_li: Vec<u32>,
}

/// One overflow deadline whose address stays stable for the kernel.
///
/// A `Vec<T>` may move its elements when it grows, but the kernel holds the
/// address of every armed timespec, so each overflow slot owns its allocation.
struct TsBox(Box<abi::KernelTimespec>);

impl Deref for TsBox {
  type Target = abi::KernelTimespec;

  #[inline]
  fn deref(&self) -> &Self::Target {
    &self.0
  }
}

impl DerefMut for TsBox {
  #[inline]
  fn deref_mut(&mut self) -> &mut Self::Target {
    &mut self.0
  }
}

impl Default for LinkTs {
  fn default() -> Self {
    Self::new(0)
  }
}

impl LinkTs {
  /// Whether any slot owns a timespec address the kernel may still read.
  pub(crate) fn has_live_kernel_slot(&self) -> bool {
    self
      .state_li
      .iter()
      .any(|state| matches!(state, TsState::Armed | TsState::Abandoned | TsState::Update))
  }

  /// Sizes the preallocated table to the submission depth.
  pub(crate) fn new(cap: usize) -> Self {
    Self {
      slot_li: vec![abi::KernelTimespec::default(); cap],
      state_li: vec![TsState::Free; cap],
      gen_li: vec![0; cap],
      free_li: (0..cap as u32).rev().collect(),
      extra_li: Vec::new(),
      extra_free_li: Vec::new(),
    }
  }

  /// Reserves one deadline and reports its tag and timespec address.
  ///
  /// A slot only leaves the table through [`Self::take_fired`] while an expiry
  /// record names its tag, so a handed-out tag never carries an old record.
  pub(crate) fn alloc(&mut self, dur: Duration) -> (LinkTag, u64) {
    let ts = abi::KernelTimespec {
      // The kernel widens `tv_sec` into an s64 nanosecond ktime, so the second
      // count is clamped below that product instead of wrapping into a
      // negative deadline that expires immediately.
      tv_sec: dur.as_secs().min(MAX_KTIME_SEC) as i64,
      tv_nsec: i64::from(dur.subsec_nanos()),
    };
    if let Some(idx) = self.free_li.pop() {
      self.slot_li[idx as usize] = ts;
      self.state_li[idx as usize] = TsState::Armed;
      let gen_no = self.bump_gen(idx as usize);
      let tag = UDATA_LINK_BASE + u64::from(idx);
      let addr = (&raw const self.slot_li[idx as usize]).addr() as u64;
      return (LinkTag { tag, r#gen: gen_no }, addr);
    }
    let fixed_cap = self.slot_li.len();
    let idx = match self.extra_free_li.pop() {
      Some(idx) => {
        *self.extra_li[idx as usize] = ts;
        idx
      }
      None => {
        self.extra_li.push(TsBox(Box::new(ts)));
        (self.extra_li.len() - 1) as u32
      }
    };
    // The overflow table grows past the preallocated slots, so the generation
    // and state tables grow with it.
    let off = fixed_cap + idx as usize;
    if self.state_li.len() <= off {
      self.state_li.resize(off + 1, TsState::Free);
    }
    if self.gen_li.len() <= off {
      self.gen_li.resize(off + 1, 0);
    }
    self.state_li[off] = TsState::Armed;
    let gen_no = self.bump_gen(off);
    let addr = (&raw const *self.extra_li[idx as usize]).addr() as u64;
    let tag = UDATA_LINK_BASE + (fixed_cap + idx as usize) as u64;
    (LinkTag { tag, r#gen: gen_no }, addr)
  }

  /// Releases a deadline that never reached the kernel.
  ///
  /// The caller has just taken the tag from [`Self::alloc`] and the ring
  /// rejected the entry, so no other allocation can have reused the slot in
  /// between and this release needs no generation check. Every call that can
  /// race with a new owner goes through [`Self::abandon`] or
  /// [`Self::take_fired`] and carries the generation instead.
  pub(crate) fn release_unarmed(&mut self, tag: u64) {
    let Some((idx, overflow)) = self.locate(tag) else {
      return;
    };
    self.release_at(idx, overflow);
  }

  /// Marks the deadline of `tag` as unowned by any request.
  ///
  /// The requesting future was dropped, so nothing will ever call
  /// [`Self::take_fired`] for this tag. A record the kernel already reported is
  /// consumed here; otherwise the slot is marked abandoned and
  /// [`Self::complete`] releases it when the entry lands, instead of recording
  /// an expiry no request would read. A reservation that already lost its slot
  /// to a newer allocation (its generation no longer matches) needs nothing: the
  /// slot is not this future's to mark or release.
  pub(crate) fn abandon(&mut self, tag: u64, gen_no: u64) {
    let Some((idx, overflow)) = self.live_slot(tag, Some(gen_no)) else {
      return;
    };
    match *self.state_mut(idx, overflow) {
      // The kernel reported the expiry before the future was dropped, and that
      // record is what still reserves the slot.
      TsState::Fired => self.release_at(idx, overflow),
      // The completion of such a tag releases the slot directly, because no
      // request is left to read an expiry record.
      TsState::Armed => *self.state_mut(idx, overflow) = TsState::Abandoned,
      TsState::Abandoned | TsState::Update | TsState::Free => {}
    }
  }

  /// Marks the slot as backing an `IORING_OP_TIMEOUT_REMOVE` update entry.
  ///
  /// The update keeps its timespec alive until the kernel completes the removal
  /// opcode, which releases the slot without counting as a linked timeout CQE.
  pub(crate) fn mark_update(&mut self, tag: u64, gen_no: u64) {
    let Some((idx, overflow)) = self.live_slot(tag, Some(gen_no)) else {
      return;
    };
    match *self.state_mut(idx, overflow) {
      TsState::Fired => self.release_at(idx, overflow),
      TsState::Armed => *self.state_mut(idx, overflow) = TsState::Update,
      TsState::Abandoned | TsState::Update | TsState::Free => {}
    }
  }

  /// Handles the completion of the deadline entry named by `tag`, reporting
  /// whether it completed a linked timeout (`IORING_OP_LINK_TIMEOUT`).
  ///
  /// The completion carries only the tag, so the generation is read from the
  /// slot: an armed deadline keeps its slot reserved until this report, which
  /// means the slot still belongs to the allocation that armed the entry.
  ///
  /// An expired entry keeps its reservation pending so the request can report a
  /// timeout; every other result releases the slot at once, because the request
  /// was not cancelled by this deadline. A reservation whose request is already
  /// gone is released instead of recorded, so an abandoned deadline cannot hold
  /// its slot.
  pub(crate) fn complete(&mut self, tag: u64, expired: bool) -> bool {
    let Some((idx, overflow)) = self.live_slot(tag, None) else {
      return false;
    };
    let state = *self.state_mut(idx, overflow);
    match state {
      // The request is already gone, so no expiry record is needed.
      TsState::Abandoned => {
        self.release_at(idx, overflow);
        true
      }
      // A timeout update shares the tag space to keep its timespec pinned, but
      // completes an `OP_TIMEOUT_REMOVE` entry rather than `OP_LINK_TIMEOUT`.
      TsState::Update => {
        self.release_at(idx, overflow);
        false
      }
      // An expiry record keeps the slot reserved for the request.
      TsState::Armed if expired => {
        *self.state_mut(idx, overflow) = TsState::Fired;
        true
      }
      // Any other result releases the slot at once, because the request was not
      // cancelled by this deadline.
      TsState::Armed => {
        self.release_at(idx, overflow);
        true
      }
      TsState::Fired | TsState::Free => false,
    }
  }

  /// Consumes the expiry record of the reservation named by `tag` and `gen_no`,
  /// reporting whether it fired.
  #[must_use]
  pub(crate) fn take_fired(&mut self, tag: u64, gen_no: u64) -> bool {
    let Some((idx, overflow)) = self.live_slot(tag, Some(gen_no)) else {
      return false;
    };
    if *self.state_mut(idx, overflow) != TsState::Fired {
      return false;
    }
    // The slot stayed reserved while the record was pending, so this is what
    // makes the tag reusable again.
    self.release_at(idx, overflow);
    true
  }

  /// Steps the generation of the slot at tag offset `off` and returns it.
  fn bump_gen(&mut self, off: usize) -> u64 {
    let gen_no = &mut self.gen_li[off];
    *gen_no += 1;
    *gen_no
  }

  /// Resolves `tag` to a live slot and optionally verifies its generation.
  ///
  /// Returns `None` when `tag` names a free slot, no slot at all, or a slot
  /// owned by another generation, which makes a stale reservation a no-op.
  fn live_slot(&self, tag: u64, gen_no: Option<u64>) -> Option<(u32, bool)> {
    let (idx, overflow) = self.locate(tag)?;
    let off = self.off(idx, overflow);
    if *self.state_li.get(off)? == TsState::Free {
      return None;
    }
    if gen_no.is_some_and(|gen_no| self.gen_li.get(off).copied() != Some(gen_no)) {
      return None;
    }
    Some((idx, overflow))
  }

  /// Tag offset of the slot at `(idx, overflow)` in the parallel tables.
  #[inline]
  fn off(&self, idx: u32, overflow: bool) -> usize {
    if overflow {
      self.slot_li.len() + idx as usize
    } else {
      idx as usize
    }
  }

  /// Mutable state of a live slot.
  ///
  /// The caller resolved the slot through [`Self::live_slot`], so the index is
  /// inside the state table.
  #[inline]
  fn state_mut(&mut self, idx: u32, overflow: bool) -> &mut TsState {
    let off = self.off(idx, overflow);
    &mut self.state_li[off]
  }

  /// Resolves `tag` to its slot index and reports whether it lives in the
  /// overflow table.
  fn locate(&self, tag: u64) -> Option<(u32, bool)> {
    let off = tag.checked_sub(UDATA_LINK_BASE)?;
    let idx = u32::try_from(off).ok()?;
    let fixed_cap = self.slot_li.len() as u32;
    match idx.checked_sub(fixed_cap) {
      Some(overflow_idx) => Some((overflow_idx, true)),
      None => Some((idx, false)),
    }
  }

  /// Frees the slot at `(idx, overflow)` unconditionally.
  fn release_at(&mut self, idx: u32, overflow: bool) {
    let off = self.off(idx, overflow);
    let Some(state) = self.state_li.get_mut(off) else {
      return;
    };
    if *state == TsState::Free {
      return;
    }
    *state = TsState::Free;
    if overflow {
      self.extra_free_li.push(idx);
      return;
    }
    self.free_li.push(idx);
  }
}
