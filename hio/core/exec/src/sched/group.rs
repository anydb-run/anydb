//! Weighted fair queueing groups and their per-core scheduling table.

use core::{mem::size_of, num::NonZeroU32, ptr::NonNull};

use super::DEFAULT_PREEMPT_SLICE_NS;
use crate::{queue::ReadyQueue, task::TaskHdr};

/// Maximum number of scheduling groups available per core.
pub const MAX_SCHED_GROUP: usize = 8;

/// Default fair-share weight assigned to every newly initialized group.
pub const DEFAULT_SHARE: u32 = 1000;

/// Base denominator used when scaling elapsed time into virtual runtime.
const BASE_SHARE: u128 = DEFAULT_SHARE as u128;

/// Fractional bits of the precomputed reciprocal share.
///
/// A charge becomes one multiply and one shift instead of a 128-bit division,
/// and the rounding error of the reciprocal stays far below one nanosecond of
/// virtual time over a full scheduling window.
const RECIP_SHIFT: u32 = 32;

/// Precomputes the fixed-point reciprocal of `share` scaled by [`BASE_SHARE`].
///
/// The hot [`SchedGroupTable::charge`] path multiplies the elapsed time by this
/// value and shifts it right, which reproduces `dt_ns * DEFAULT_SHARE / share`
/// without a division. Shares that divide `BASE_SHARE << RECIP_SHIFT` exactly,
/// such as the default `1000` and the common `100`, convert without any error.
///
/// `share` is non-zero by construction at every entry point.
#[inline]
const fn inv_share_of(share: u32) -> u64 {
  ((BASE_SHARE << RECIP_SHIFT) / share as u128) as u64
}

/// Virtual runtime offset triggering a rebase across active groups.
///
/// The offset only carries the inter-group debt, so rebasing it keeps the WFQ
/// ordering untouched while leaving enough headroom for the share-scaled
/// deltas: even a `1:1000` weight ratio stays `2^50` below `u64::MAX` when the
/// offset is rebased every ~18 minutes of CPU time for the least-charged group.
const REBASE_THRESHOLD: u64 = 1_u64 << 40;

/// Identifier of one per-core weighted scheduling group (`0..MAX_SCHED_GROUP`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SchedGroup(u8);

impl SchedGroup {
  /// Default scheduling group used by root tasks and plain [`crate::spawn_local`].
  pub const DEFAULT: Self = Self(0);

  /// Converts a raw group index in `0..MAX_SCHED_GROUP` into a [`SchedGroup`].
  #[inline]
  pub const fn from_raw(id: u8) -> Option<Self> {
    if (id as usize) < MAX_SCHED_GROUP {
      Some(Self(id))
    } else {
      None
    }
  }

  /// Returns the zero-based raw group identifier.
  #[inline]
  pub const fn as_u8(self) -> u8 {
    self.0
  }

  /// Returns the zero-based table index.
  #[inline]
  pub const fn index(self) -> usize {
    self.0 as usize
  }
}

impl Default for SchedGroup {
  #[inline]
  fn default() -> Self {
    Self::DEFAULT
  }
}

/// Queue of one auxiliary scheduling group (`1..MAX_SCHED_GROUP`).
///
/// An auxiliary group keeps the same LIFO-slot streak cap and intrusive FIFO
/// chain as group 0 without an inline ring, which is exactly [`ReadyQueue`] with
/// a zero-capacity ring. The alias keeps the WFQ table naming its queues.
pub(crate) type GroupQueue = ReadyQueue<0>;

// An auxiliary queue keeps the footprint of the former dedicated chain type:
// two pointers, the LIFO slot and streak plus the overflow cursors.
const _: () = assert!(size_of::<GroupQueue>() <= 40);

/// Per-core WFQ scheduling table covering groups `0..MAX_SCHED_GROUP`.
pub(crate) struct SchedGroupTable {
  share_li: [u32; MAX_SCHED_GROUP],
  inv_share_li: [u64; MAX_SCHED_GROUP],
  vruntime_li: [u64; MAX_SCHED_GROUP],
  extra_li: [GroupQueue; MAX_SCHED_GROUP - 1],
  non_default_mask: u8,
}

impl SchedGroupTable {
  /// Creates a table with default equal shares across all groups.
  pub(crate) const fn new() -> Self {
    Self {
      share_li: [DEFAULT_SHARE; MAX_SCHED_GROUP],
      inv_share_li: [inv_share_of(DEFAULT_SHARE); MAX_SCHED_GROUP],
      vruntime_li: [0; MAX_SCHED_GROUP],
      extra_li: [const { GroupQueue::new() }; MAX_SCHED_GROUP - 1],
      non_default_mask: 0,
    }
  }

  /// Sets the scheduling share of `group`.
  #[inline]
  pub(crate) fn set_share(&mut self, group: SchedGroup, share: NonZeroU32) {
    let share = share.get();
    self.share_li[group.index()] = share;
    // The reciprocal is refreshed here alone, so `charge` never divides.
    self.inv_share_li[group.index()] = inv_share_of(share);
  }

  /// Returns the current scheduling share of `group`.
  #[inline]
  pub(crate) fn share(&self, group: SchedGroup) -> u32 {
    self.share_li[group.index()]
  }

  /// Bitmask of non-empty groups among `1..MAX_SCHED_GROUP`.
  #[inline]
  pub(crate) const fn non_default_mask(&self) -> u8 {
    self.non_default_mask
  }

  /// Minimum `vruntime` across active groups indicated by `mask`.
  ///
  /// Returns `None` for an empty mask instead of a sentinel value, so callers
  /// never confuse "no group is runnable" with a real zero-sized virtual time.
  fn min_vruntime(&self, mask: u8) -> Option<u64> {
    let mut min_v: Option<u64> = None;
    let mut rem = mask;
    while rem != 0 {
      let gid = rem.trailing_zeros() as usize;
      rem &= rem - 1;
      let v = self.vruntime_li[gid];
      min_v = Some(min_v.map_or(v, |cur| cur.min(v)));
    }
    min_v
  }

  /// Normalizes Group `0` `vruntime` when it wakes up alongside active extra groups.
  ///
  /// An idle group must not bank the virtual time the active groups spent while
  /// it had nothing to run, otherwise its first wake-up would monopolize the
  /// core until it repaid that imaginary debt. Raising it to the least-charged
  /// active extra group keeps it immediately eligible (it ties that group, and
  /// `pick_wfq` breaks the tie towards the lower index) without granting a
  /// burst.
  #[inline]
  pub(crate) fn normalize_group0_on_wake(&mut self) {
    let Some(min_other) = self.min_vruntime(self.non_default_mask) else {
      return;
    };
    if self.vruntime_li[0] < min_other {
      self.vruntime_li[0] = min_other;
    }
  }

  /// Drops every accumulated virtual runtime once the core has gone idle.
  ///
  /// An entirely idle core owes no virtual time to anyone, so carrying the debt
  /// of the previous active window forward would make a high-share group pay for
  /// time it never consumed as soon as work returns. Group 0 is reset as well,
  /// because no pairwise debt survives across an idle window either.
  #[inline]
  pub(crate) fn reset_vruntime_on_idle(&mut self) {
    self.vruntime_li.fill(0);
  }

  /// Enqueues `hdr` into extra group `gid` (`1..MAX_SCHED_GROUP`), returning the
  /// updated `non_default_mask`.
  ///
  /// # Safety
  ///
  /// `hdr` must point to a live `TaskCell` owned by the current thread and carry
  /// one unqueued local reference. `gid` must lie in `1..MAX_SCHED_GROUP`.
  pub(crate) unsafe fn push_extra(
    &mut self,
    gid: u8,
    hdr: NonNull<TaskHdr>,
    fifo: bool,
    group0_active: bool,
    self_requeue: bool,
  ) -> u8 {
    let idx = usize::from(gid) - 1;
    let bit = 1_u8 << gid;
    if (self.non_default_mask & bit) == 0 {
      // A group that was idle while others ran wakes up with a stale, too-low
      // virtual runtime. Raising it to the least-charged runnable group avoids
      // the wake-up burst that would otherwise starve every other group. A
      // self-requeue is excluded: that group never stopped being runnable, so
      // its current virtual runtime is already the fair one.
      if !self_requeue
        && let Some(floor) = self.min_vruntime(self.non_default_mask | u8::from(group0_active))
      {
        let slot = &mut self.vruntime_li[usize::from(gid)];
        if *slot < floor {
          *slot = floor;
        }
      }
      self.non_default_mask |= bit;
    }
    let q = &mut self.extra_li[idx];
    // SAFETY: caller transfers one unqueued owner-thread task reference.
    unsafe {
      if fifo {
        q.push_fifo(hdr);
      } else {
        q.push_lifo(hdr);
      }
    }
    self.non_default_mask
  }

  /// Picks the active group with the lowest virtual runtime.
  #[inline]
  pub(crate) fn pick_wfq(&self, group0_active: bool) -> Option<usize> {
    let mut rem = self.non_default_mask | u8::from(group0_active);
    if rem == 0 {
      return None;
    }
    let mut best_gid = rem.trailing_zeros() as usize;
    let mut best_v = self.vruntime_li[best_gid];
    rem &= rem - 1;
    while rem != 0 {
      let gid = rem.trailing_zeros() as usize;
      rem &= rem - 1;
      let v = self.vruntime_li[gid];
      if v < best_v {
        best_v = v;
        best_gid = gid;
      }
    }
    Some(best_gid)
  }

  /// Pops one task from extra group `gid` (`1..MAX_SCHED_GROUP`) and refreshes
  /// `non_default_mask`.
  ///
  /// A set bit in `non_default_mask` means the group queue is non-empty, so the
  /// pop always yields a task. The bit is cleared once the queue drains.
  pub(crate) fn pop_extra(&mut self, gid: usize) -> NonNull<TaskHdr> {
    let q = &mut self.extra_li[gid - 1];
    // SAFETY: `pick_wfq`/`pop_any_extra` only name a group whose mask bit is
    // set, and the bit is set iff the queue is non-empty.
    let hdr = unsafe { q.pop().unwrap_unchecked() };
    if q.is_empty() {
      self.non_default_mask &= !(1_u8 << gid);
    }
    hdr
  }

  /// Pops one task from any non-empty auxiliary group during shutdown.
  pub(crate) fn pop_any_extra(&mut self) -> NonNull<TaskHdr> {
    // A set bit means that group's queue is non-empty.
    let gid = self.non_default_mask.trailing_zeros() as usize;
    self.pop_extra(gid)
  }

  /// Accounts `dt_ns` of execution time to `gid` scaled by its fair share.
  ///
  /// The charge is capped at `slice_ns`, the cooperative slice the caller
  /// configured. `dt_ns` is the wall-clock delta between two polls, so it
  /// includes any time the core thread spent off-CPU because the OS preempted
  /// it. Charging that whole span would debit the preempted group dozens of
  /// slices and force WFQ to starve it until the debt was repaid, which breaks
  /// the "share decides the fraction" contract. Clamping keeps each poll's
  /// contribution to at most one slice regardless of how long the host held
  /// the thread.
  ///
  /// A poll that genuinely overran its slice (a task blocking inside `poll`)
  /// is likewise charged one slice only, so it under- rather than over-counts
  /// CPU. That trade is deliberate: an overrunning poll already monopolised
  /// the core, blocking work belongs on the blocking pool, and the WFQ must
  /// not punish the other groups for its blocking duration. This keeps the
  /// hot path free of a per-poll CPU-clock syscall.
  ///
  /// One poll always records at least one virtual nanosecond: a zero-length
  /// poll would otherwise charge nothing and keep starved groups from ever
  /// overtaking the group that keeps re-queueing itself. A zero slice only
  /// changes the preemption cadence, so the charge is capped at
  /// [`DEFAULT_PREEMPT_SLICE_NS`] instead of collapsing to one nanosecond;
  /// shares above [`DEFAULT_SHARE`] keep their ratio. The scaled delta is clamped
  /// instead of truncated, so a pathological poll duration can never wrap a
  /// virtual runtime and silently invert the WFQ order; the rebase then
  /// subtracts the common offset from every group, which keeps the pair-wise
  /// debt (the only value `pick_wfq` compares) unchanged. The share scaling is
  /// one multiply and one shift by the precomputed reciprocal, so the hot path
  /// issues no integer division at all.
  ///
  /// The rebase scan only runs when it can possibly subtract something: while
  /// the charged group is still active and below [`REBASE_THRESHOLD`], the
  /// active minimum is at most its own virtual time, so no rebase is due.
  #[inline]
  pub(crate) fn charge(&mut self, gid: usize, dt_ns: u64, slice_ns: u64, active_mask: u8) {
    // A zero slice only changes preemption cadence; it must not collapse the
    // accounting unit. Charge against the default slice instead of 1 ns so
    // shares above `DEFAULT_SHARE` keep their ratio.
    let cap_ns = if slice_ns == 0 {
      DEFAULT_PREEMPT_SLICE_NS
    } else {
      slice_ns
    };
    let dt_ns = dt_ns.min(cap_ns);
    let scaled = u128::from(dt_ns) * u128::from(self.inv_share_li[gid]);
    let delta = u64::try_from(scaled >> RECIP_SHIFT)
      .unwrap_or(u64::MAX)
      .max(1);
    self.vruntime_li[gid] = self.vruntime_li[gid].saturating_add(delta);
    // A rebase needs every active group above the threshold, and `gid` is one
    // of them while its queue still holds work, so its own virtual time alone
    // decides whether the scan could change the table. `gid` indexes the
    // `MAX_SCHED_GROUP`-wide table that `pick_wfq` draws `active_mask` from, so
    // the shift below never reaches the `u8` width.
    if active_mask & (1_u8 << gid) != 0 && self.vruntime_li[gid] <= REBASE_THRESHOLD {
      return;
    }
    let Some(min_v) = self.min_vruntime(active_mask) else {
      return;
    };
    if min_v > REBASE_THRESHOLD {
      for v in &mut self.vruntime_li {
        *v = v.saturating_sub(min_v);
      }
    }
  }
}

#[cfg(feature = "test-support")]
#[doc(hidden)]
pub mod __test_group {
  use core::num::NonZeroU32;

  use super::{REBASE_THRESHOLD, SchedGroup, SchedGroupTable};

  pub const __REBASE_THRESHOLD: u64 = REBASE_THRESHOLD;

  pub struct TestGroupTable(SchedGroupTable);

  impl Default for TestGroupTable {
    fn default() -> Self {
      Self::new()
    }
  }

  impl TestGroupTable {
    pub fn new() -> Self {
      Self(SchedGroupTable::new())
    }

    pub fn set_share(&mut self, group: SchedGroup, share: NonZeroU32) {
      self.0.set_share(group, share);
    }

    pub fn set_non_default_mask(&mut self, mask: u8) {
      self.0.non_default_mask = mask;
    }

    pub fn set_vruntime_li(&mut self, li: [u64; 8]) {
      self.0.vruntime_li = li;
    }

    pub fn vruntime_li(&self) -> &[u64; 8] {
      &self.0.vruntime_li
    }

    pub fn pick_wfq(&self, group0_active: bool) -> Option<usize> {
      self.0.pick_wfq(group0_active)
    }

    pub fn charge(&mut self, gid: usize, dt_ns: u64, slice_ns: u64, active_mask: u8) {
      self.0.charge(gid, dt_ns, slice_ns, active_mask);
    }
  }
}
