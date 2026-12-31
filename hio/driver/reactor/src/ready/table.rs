//! Generation-checked slot table mapping kernel user values to sockets.

use std::{
  rc::{Rc, Weak},
  task::Waker,
};

use hio_slab::{GEN_MAX, READY_PER_SEG, ReadyKey};

use super::sock::SockReady;

/// One generation-guarded slot of the per-socket readiness table.
pub(super) struct SockSlot {
  /// Generation of the live key, or zero while the slot is free.
  key_gen: u32,
  /// Generation the next handout at this index returns.
  next_gen: u32,
  /// Socket that owns the slot while it is live.
  ready: Weak<SockReady>,
}

impl SockSlot {
  /// A free slot whose next handout carries `next_gen`.
  const fn new(next_gen: u32) -> Self {
    Self {
      key_gen: 0,
      next_gen,
      ready: Weak::new(),
    }
  }
}

/// Advances a generation, wrapping to one so zero stays the free marker.
#[inline]
const fn advance_gen(r#gen: u32) -> u32 {
  if r#gen == GEN_MAX { 1 } else { r#gen + 1 }
}

/// Physical generation of a monotonic logical generation.
///
/// Keys only carry the `1..=GEN_MAX` remainder, while the floor that seeds a
/// segment keeps counting, so the physical value wraps without the floor ever
/// saturating or moving behind an older history.
#[inline]
const fn phys(r#gen: u64) -> u32 {
  (r#gen % GEN_MAX as u64) as u32 + 1
}

/// Cyclic distance from `from` to `to` on the `1..=GEN_MAX` generation ring.
#[inline]
const fn gen_dist(from: u32, to: u32) -> u32 {
  (to + GEN_MAX - from) % GEN_MAX
}

/// One segment of the readiness table, matching [`READY_PER_SEG`].
struct ReadySeg {
  /// Slots of the segment currently live.
  live: u16,
  /// Logical generation the segment's slots started from.
  seed: u64,
}

/// Generation-checked map from a kernel user value to one socket's readiness.
///
/// The hot paths never consult this table: each socket owns its [`SockReady`]
/// directly. Only event dispatch, adoption and release touch the slots, and
/// each slot keeps a weak handle so a socket dropped without a release cannot
/// keep its state alive.
pub struct SockReadyTable {
  /// Slots of every allocated segment, in index order.
  pub(super) slot_li: Vec<SockSlot>,
  /// Indices of the slots a registration may claim.
  pub(super) free_li: Vec<u32>,
  /// Accounting of every allocated segment, in index order.
  seg_li: Vec<ReadySeg>,
  /// Slots currently bound to a live socket.
  live_cnt: usize,
  /// Logical generation every newly opened segment starts from.
  ///
  /// A closed trailing segment takes its slots and free indices away; a later
  /// segment opened at the same array position must hand out keys above every
  /// generation the removed slots ever carried, so a stale kernel event cannot
  /// resolve to a recycled slot. The counter is monotonic while the physical
  /// key generation wraps, so a reclaimed floor never saturates.
  gen_floor: u64,
}

impl SockReadyTable {
  /// Empty table that opens its first segment on demand.
  #[inline]
  pub fn new() -> Self {
    Self {
      slot_li: Vec::new(),
      free_li: Vec::new(),
      seg_li: Vec::new(),
      live_cnt: 0,
      gen_floor: 0,
    }
  }

  /// Hands out one slot and binds it to `ready`.
  pub fn register(&mut self, ready: Weak<SockReady>) -> ReadyKey {
    let idx = match self.free_li.pop() {
      Some(idx) => idx,
      None => self.open_seg(),
    };
    self.seg_li[idx as usize / READY_PER_SEG].live += 1;
    let slot = &mut self.slot_li[idx as usize];
    let key = ReadyKey::new(idx, slot.next_gen);
    slot.key_gen = key.r#gen;
    slot.next_gen = advance_gen(slot.next_gen);
    slot.ready = ready;
    self.live_cnt += 1;
    key
  }

  /// Opens one segment and returns its first slot index.
  fn open_seg(&mut self) -> u32 {
    let base = self.slot_li.len() as u32;
    debug_assert_eq!(
      (base as usize) / READY_PER_SEG,
      self.seg_li.len(),
      "slots must grow in whole segments"
    );
    let seed = self.gen_floor;
    let start = phys(seed);
    self
      .slot_li
      .extend((0..READY_PER_SEG).map(|_| SockSlot::new(start)));
    self.seg_li.push(ReadySeg { live: 0, seed });
    // `base` is handed back as the new slot, so it must never enter the claim
    // list: pushing the whole range would leave `base` on top, and the next
    // registration would pop it and overwrite this very slot. Push the rest in
    // reverse so the lowest remaining index leaves the list first.
    self
      .free_li
      .extend(((base + 1)..base + READY_PER_SEG as u32).rev());
    base
  }

  /// Releases the live slot named by `key`.
  pub fn unregister(&mut self, key: ReadyKey) -> bool {
    let Some(slot) = self.slot_li.get_mut(key.idx as usize) else {
      return false;
    };
    if slot.key_gen == 0 || slot.key_gen != key.r#gen {
      return false;
    }
    slot.key_gen = 0;
    slot.ready = Weak::new();
    self.live_cnt -= 1;
    self.seg_li[key.idx as usize / READY_PER_SEG].live -= 1;
    // Generations wrap instead of retiring, so every released index returns to
    // the claim list.
    self.free_li.push(key.idx);
    true
  }

  /// Upgrades the live slot named by `key`.
  #[inline]
  pub fn lookup(&self, key: ReadyKey) -> Option<Rc<SockReady>> {
    if key.r#gen == 0 {
      return None;
    }
    let slot = self.slot_li.get(key.idx as usize)?;
    if slot.key_gen != key.r#gen {
      return None;
    }
    slot.ready.upgrade()
  }

  /// Marks every live socket closed and moves the wakers of parked waiters into
  /// `out`.
  ///
  /// The owning loop calls this while it is being destroyed: nothing can arm or
  /// deliver kernel readiness after that, so a residual handle must report
  /// `EBADF` on its next poll instead of parking forever on a dead owner.
  pub fn close_all(&mut self, out: &mut Vec<Waker>) {
    for slot in &self.slot_li {
      if slot.key_gen == 0 {
        continue;
      }
      if let Some(ready) = slot.ready.upgrade() {
        ready.mark_closed(out);
      }
    }
  }

  /// Drops the trailing run of fully free segments and reports how many closed.
  ///
  /// Only a trailing segment can leave the table; an interior empty segment
  /// keeps its slots on the claim list and is reused in place, so the idle pass
  /// reports no work for it. The next segment starts at the furthest logical
  /// generation any removed slot would hand out next, which keeps every stale
  /// kernel event from resolving to a recycled slot. Each segment records the
  /// floor it started from, so an older segment that outlived a later one still
  /// advances past its own history instead of wrapping to it. Generations wrap
  /// at [`GEN_MAX`], so a slot that used the last generation continues at one
  /// instead of retiring and the floor wraps with it.
  pub fn reclaim_idle(&mut self) -> usize {
    let keep_seg = self
      .seg_li
      .iter()
      .rposition(|seg| seg.live != 0)
      .map_or(0, |seg_idx| seg_idx + 1);
    if keep_seg == self.seg_li.len() {
      return 0;
    }
    let mut floor = self.gen_floor;
    for (seg_idx, seg) in self.seg_li.iter().enumerate().skip(keep_seg) {
      let start = phys(seg.seed);
      let slot_base = seg_idx * READY_PER_SEG;
      let mut step = 0;
      for slot in &self.slot_li[slot_base..slot_base + READY_PER_SEG] {
        step = step.max(gen_dist(start, slot.next_gen));
      }
      floor = floor.max(seg.seed + u64::from(step));
    }
    self.gen_floor = floor;
    let closed_cnt = self.seg_li.len() - keep_seg;
    self.seg_li.truncate(keep_seg);
    self.slot_li.truncate(keep_seg * READY_PER_SEG);
    let slot_cap = (keep_seg * READY_PER_SEG) as u32;
    // A closed trailing segment leaves the slot array, and its free indices
    // leave the claim list with it.
    self.free_li.retain(|&idx| idx < slot_cap);
    closed_cnt
  }

  /// Slots currently bound to a live socket.
  #[inline]
  pub fn live_cnt(&self) -> usize {
    self.live_cnt
  }

  /// Segments currently allocated.
  #[inline]
  pub fn live_seg_cnt(&self) -> usize {
    self.seg_li.len()
  }

  /// Whether the trailing segment holds no live slot, so the idle pass has
  /// something to reclaim.
  #[inline]
  pub fn has_idle_seg(&self) -> bool {
    self.seg_li.last().is_some_and(|seg| seg.live == 0)
  }
}

impl Default for SockReadyTable {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}
