//! Four-level bitmap timing wheel and its intrusive nodes.

use alloc::vec::Vec;
use core::{
  cell::{Cell, UnsafeCell},
  marker::{PhantomData, PhantomPinned},
  mem::offset_of,
  num::NonZeroU64,
  ptr::{self, NonNull},
  task::Waker,
};

use hio_slab::{IntrusiveList, LinkNode, LinkTarget};
use hio_trait::assert_size;

/// Number of levels of the timing wheel.
pub(crate) const LEVEL_CNT: usize = 4;
/// Number of slots in one level.
pub(crate) const SLOT_PER_LEVEL: usize = 64;
/// Total number of slots across every level.
pub const SLOT_CNT: usize = LEVEL_CNT * SLOT_PER_LEVEL;
/// Bits of a tick number that one level covers.
const BIT_PER_LEVEL: usize = 6;
/// Low bits of a tick number that select a slot inside one level.
const SLOT_MASK: u64 = SLOT_PER_LEVEL as u64 - 1;
/// One base tick of the wheel, in nanoseconds.
pub const NS_PER_TICK: u64 = 1_000_000;
/// Non-zero form of [`NS_PER_TICK`], for the tick-typed constructors.
pub const NS_PER_TICK_NZ: NonZeroU64 = NonZeroU64::MIN.saturating_add(NS_PER_TICK - 1);

const _: () = assert!(NS_PER_TICK > 0);
/// Ticks covered by the whole wheel before a timer replays.
pub(crate) const WHEEL_SPAN: u64 = 1u64 << (BIT_PER_LEVEL * LEVEL_CNT);
/// Slot sentinel for sub-tick deadlines tracked outside the bitmap levels.
const SUB_MS_SLOT: u16 = SLOT_CNT as u16;
/// Slot index of a node that is not linked in any slot.
const UNLINKED: u16 = u16::MAX;

assert_size!([IntrusiveList<TimerNode>; SLOT_CNT], 4096);

/// Node a wait future embeds to link itself into the wheel.
///
/// The wheel moves the node between slots while the owning future only holds a
/// shared borrow, so every mutated field is either a `Cell` or behind an
/// `UnsafeCell`. `PhantomPinned` forbids any move once the node is linked.
#[repr(C)]
pub struct TimerNode {
  /// Intrusive links used by the slot list.
  link: LinkNode,
  /// Absolute deadline measured from the wheel origin, in nanoseconds.
  deadline_ns: Cell<u64>,
  /// Flat slot index, or [`UNLINKED`] when the node waits outside the wheel.
  slot_idx: Cell<u16>,
  /// Position inside `TimerWheel::sub_ms` while `slot_idx == SUB_MS_SLOT`.
  heap_idx: Cell<u32>,
  /// Set once the deadline passed and the owning future may finish.
  fired: Cell<bool>,
  /// Waker of the polling task, refreshed on every re-poll.
  waker: UnsafeCell<Option<Waker>>,
  /// Keeps the node pinned while linked.
  _pin: PhantomPinned,
}

// SAFETY: `link` is a `LinkNode` field fixed at the offset reported by
// `offset_of!`, and a node is pinned for the whole time it is linked.
unsafe impl LinkTarget for TimerNode {
  const NODE_OFFSET: usize = offset_of!(TimerNode, link);
}

impl TimerNode {
  /// Creates an unlinked node whose deadline is `deadline_ns`.
  #[inline]
  pub const fn new(deadline_ns: u64) -> Self {
    Self {
      link: LinkNode::new(),
      deadline_ns: Cell::new(deadline_ns),
      slot_idx: Cell::new(UNLINKED),
      heap_idx: Cell::new(0),
      fired: Cell::new(false),
      waker: UnsafeCell::new(None),
      _pin: PhantomPinned,
    }
  }

  /// Absolute deadline of this node measured from the wheel origin.
  #[inline]
  pub fn deadline_ns(&self) -> u64 {
    self.deadline_ns.get()
  }

  /// Whether the node is linked in a wheel slot.
  #[inline]
  pub fn is_armed(&self) -> bool {
    self.slot_idx.get() != UNLINKED
  }

  /// Whether the deadline passed and the wait may finish.
  #[inline]
  pub fn is_fired(&self) -> bool {
    self.fired.get()
  }
}

/// Reads the deadline of `node`.
///
/// # Safety
///
/// `node` must point to a live `TimerNode`.
#[inline]
unsafe fn node_deadline_ns(node: NonNull<TimerNode>) -> u64 {
  // SAFETY: the caller guarantees `node` is live, and the field is a `Cell`.
  unsafe { node.as_ref() }.deadline_ns.get()
}

/// Writes the deadline of `node`.
///
/// # Safety
///
/// `node` must point to a live `TimerNode`.
#[inline]
pub(crate) unsafe fn node_deadline_ns_set(node: NonNull<TimerNode>, deadline_ns: u64) {
  // SAFETY: the caller guarantees `node` is live, and the field is a `Cell`.
  unsafe { node.as_ref() }.deadline_ns.set(deadline_ns);
}

/// Reads the flat slot index of `node`.
///
/// # Safety
///
/// `node` must point to a live `TimerNode`.
#[inline]
unsafe fn node_slot_idx(node: NonNull<TimerNode>) -> u16 {
  // SAFETY: the caller guarantees `node` is live, and the field is a `Cell`.
  unsafe { node.as_ref() }.slot_idx.get()
}

/// Writes the flat slot index of `node`.
///
/// # Safety
///
/// `node` must point to a live `TimerNode`.
#[inline]
unsafe fn node_slot_idx_set(node: NonNull<TimerNode>, idx: u16) {
  // SAFETY: the caller guarantees `node` is live, and the field is a `Cell`.
  unsafe { node.as_ref() }.slot_idx.set(idx);
}

/// Reads the sub-tick heap position of `node`.
///
/// # Safety
///
/// `node` must point to a live `TimerNode` linked in `TimerWheel::sub_ms`.
#[inline]
unsafe fn node_heap_idx(node: NonNull<TimerNode>) -> usize {
  // SAFETY: the caller guarantees `node` is live, and the field is a `Cell`.
  unsafe { node.as_ref() }.heap_idx.get() as usize
}

/// Writes the sub-tick heap position of `node`.
///
/// # Safety
///
/// `node` must point to a live `TimerNode`.
#[inline]
unsafe fn node_heap_idx_set(node: NonNull<TimerNode>, idx: usize) {
  // SAFETY: the caller guarantees `node` is live, and the field is a `Cell`.
  unsafe { node.as_ref() }.heap_idx.set(idx as u32);
}

/// Writes the fired flag of `node`.
///
/// # Safety
///
/// `node` must point to a live `TimerNode`.
#[inline]
pub(crate) unsafe fn node_fired_set(node: NonNull<TimerNode>, fired: bool) {
  // SAFETY: the caller guarantees `node` is live, and the field is a `Cell`.
  unsafe { node.as_ref() }.fired.set(fired);
}

/// Marks `node` fired and unlinked without touching any wheel slot.
///
/// # Safety
///
/// `node` must point to a live `TimerNode` that links into no wheel slot.
#[inline]
pub(crate) unsafe fn node_mark_fired_immediate(node: NonNull<TimerNode>) {
  // SAFETY: the caller guarantees `node` is live, and both fields are `Cell`s.
  unsafe {
    node_fired_set(node, true);
    node_slot_idx_set(node, UNLINKED);
  }
}

/// Pointer to the waker slot of `node`.
///
/// # Safety
///
/// `node` must point to a live `TimerNode`.
#[inline]
unsafe fn node_waker_ptr(node: NonNull<TimerNode>) -> *mut Option<Waker> {
  // SAFETY: the caller guarantees `node` is live, and only a raw pointer is
  // projected, never a reference into the node.
  unsafe { UnsafeCell::raw_get(&raw const (*node.as_ptr()).waker) }
}

/// Replaces the waker of `node` and returns the previous one.
///
/// The old waker is handed back instead of dropped, so the caller can release
/// it after the wheel borrow ended and a destructor may re-enter the wheel.
///
/// # Safety
///
/// `node` must point to a live `TimerNode`.
#[inline]
unsafe fn node_replace_waker(node: NonNull<TimerNode>, waker: Option<Waker>) -> Option<Waker> {
  // SAFETY: the caller guarantees `node` is live.
  let ptr = unsafe { node_waker_ptr(node) };
  // SAFETY: `ptr` addresses the live waker slot of `node`, and the replace
  // leaves exactly one value behind.
  unsafe { ptr::replace(ptr, waker) }
}

/// Takes the waker of `node`, leaving `None` behind.
///
/// # Safety
///
/// `node` must point to a live `TimerNode`.
#[inline]
pub(crate) unsafe fn node_take_waker(node: NonNull<TimerNode>) -> Option<Waker> {
  // SAFETY: the caller guarantees `node` is live.
  let ptr = unsafe { node_waker_ptr(node) };
  // SAFETY: `ptr` addresses the live waker slot of `node`.
  unsafe { ptr::replace(ptr, None) }
}

/// Replaces the waker of `node` only when it does not already target `waker`.
///
/// Returns the previous waker so the caller can drop it outside the wheel
/// borrow.
///
/// # Safety
///
/// `node` must point to a live `TimerNode`.
pub(super) unsafe fn node_refresh_waker(node: NonNull<TimerNode>, waker: &Waker) -> Option<Waker> {
  // SAFETY: the caller guarantees `node` is live.
  let ptr = unsafe { node_waker_ptr(node) };
  // SAFETY: `ptr` addresses the live waker slot, and only a shared borrow is
  // formed while the stored waker is compared.
  let keep = unsafe { (&*ptr).as_ref().is_some_and(|old| old.will_wake(waker)) };
  if keep {
    return None;
  }
  // SAFETY: `ptr` is the same live slot, and the replace hands the old value
  // back so the caller owns its destructor.
  unsafe { ptr::replace(ptr, Some(waker.clone())) }
}

/// One slot that must be processed next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Expiration {
  /// Level that owns the slot.
  pub level: usize,
  /// Slot index inside `level`.
  pub slot: usize,
  /// Tick at which the slot must be processed.
  pub deadline: u64,
}

/// Four-level bitmap timing wheel with an exact O(1) next-deadline query.
///
/// The type is `!Send + !Sync`: nodes hold wakers of tasks bound to one core,
/// so the wheel must never move across threads.
pub struct TimerWheel {
  /// Nanosecond reading that maps to tick zero.
  origin_ns: u64,
  /// Last clock reading fed into the wheel, in nanoseconds.
  now_ns: u64,
  /// Length of one tick in nanoseconds.
  tick_ns: u64,
  /// Tick the wheel has processed up to.
  elapsed_tick: u64,
  /// Bit `k` of `occupied[level]` is set while slot `k` of that level is filled.
  occupied: [u64; LEVEL_CNT],
  /// Intrusive slot lists, indexed by `level * SLOT_PER_LEVEL + slot`.
  slot_li: [IntrusiveList<TimerNode>; SLOT_CNT],
  /// Binary min-heap of exact nanosecond deadlines less than one tick ahead.
  ///
  /// Index zero is the earliest deadline, so an advance pops exactly the nodes
  /// that fire instead of detaching and re-inserting the whole lane. The
  /// allocation is reused across advances and keeps its capacity.
  sub_ms: Vec<NonNull<TimerNode>>,
  /// Cached absolute deadline of the earliest node linked in the wheel.
  ///
  /// Every mutation that can change the earliest deadline refreshes this cell,
  /// so a query reads it instead of scanning every level of the wheel.
  next_ns: Cell<Option<u64>>,
  /// Keeps the wheel `!Send + !Sync`.
  _marker: PhantomData<*mut ()>,
}

impl TimerWheel {
  /// Creates an empty wheel whose tick zero is `origin_ns` with the default
  /// [`NS_PER_TICK`] tick.
  #[inline]
  pub const fn new(origin_ns: u64) -> Self {
    Self::with_tick_ns(origin_ns, NS_PER_TICK_NZ)
  }

  /// Creates an empty wheel with a configurable tick length.
  ///
  /// The four levels and their 64 slots each stay exactly as they are, so the
  /// resident slot array remains 4 KB. Only the nanoseconds one tick covers
  /// changes: the whole wheel spans `WHEEL_SPAN * tick_ns` nanoseconds, which
  /// is about 4.7 hours at the default 1 ms tick, 70 minutes at 250 µs and 35
  /// minutes at 125 µs.
  #[inline]
  pub const fn with_tick_ns(origin_ns: u64, tick_ns: NonZeroU64) -> Self {
    Self {
      origin_ns,
      now_ns: origin_ns,
      tick_ns: tick_ns.get(),
      elapsed_tick: 0,
      occupied: [0; LEVEL_CNT],
      slot_li: [const { IntrusiveList::new() }; SLOT_CNT],
      sub_ms: Vec::new(),
      next_ns: Cell::new(None),
      _marker: PhantomData,
    }
  }

  /// Length of one tick of this wheel, in nanoseconds.
  #[inline]
  pub const fn tick_ns(&self) -> u64 {
    self.tick_ns
  }

  /// Longest delay the wheel represents before a timer replays, in nanoseconds.
  ///
  /// The value is `WHEEL_SPAN` ticks of this wheel, so it shrinks with a
  /// sub-millisecond tick while the level layout stays unchanged.
  #[inline]
  pub const fn span_ns(&self) -> u64 {
    WHEEL_SPAN.saturating_mul(self.tick_ns)
  }

  /// Last clock reading accepted by [`Self::advance_into`].
  #[inline]
  pub const fn now_ns(&self) -> u64 {
    self.now_ns
  }

  /// Moves the cached reading forward without processing a slot.
  ///
  /// The executor marks the reading stale only while the wheel holds no node, so
  /// no expiration can be skipped here. An empty wheel also moves its cursor to
  /// the new reading: a relative deadline armed afterwards is placed against that
  /// cursor, and one left more than a Level 0 span behind would land the node in
  /// a slot the wheel had already walked past. The cursor floors the reading so
  /// the next deadline tick stays strictly ahead; only the maximum reading takes
  /// the ceiling of `fire_all_into`, after which no node can be armed.
  #[inline]
  pub(crate) fn sync_now(&mut self, now_ns: u64) {
    if now_ns > self.now_ns {
      debug_assert!(self.is_empty(), "a stale reading implies an empty wheel");
      self.now_ns = now_ns;
      self.elapsed_tick = if now_ns == u64::MAX {
        self.deadline_tick(u64::MAX)
      } else {
        self.now_tick(now_ns)
      };
    }
  }

  /// Tick the wheel has processed up to.
  #[inline]
  pub const fn elapsed_tick(&self) -> u64 {
    self.elapsed_tick
  }

  /// Whether no node is linked in any slot or the sub-tick heap.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.sub_ms.is_empty() && self.occupied.iter().all(|&mask| mask == 0)
  }

  /// Deadline of heap slot `i`.
  #[inline]
  fn heap_deadline(&self, i: usize) -> u64 {
    // SAFETY: every caller passes an index below `sub_ms.len()`.
    let node = unsafe { *self.sub_ms.get_unchecked(i) };
    // SAFETY: heap slots only hold live pinned nodes.
    unsafe { node_deadline_ns(node) }
  }

  /// Stores the heap position back into the node that moved to slot `idx`.
  #[inline]
  fn heap_sync_idx(&mut self, idx: usize) {
    // SAFETY: every caller passes an index below `sub_ms.len()`.
    let node = unsafe { *self.sub_ms.get_unchecked(idx) };
    // SAFETY: the node is live and linked in this heap.
    unsafe { node_heap_idx_set(node, idx) };
  }

  /// Restores the heap order by moving slot `i` up.
  fn sift_up(&mut self, mut i: usize) {
    while i > 0 {
      let parent = (i - 1) / 2;
      if self.heap_deadline(parent) <= self.heap_deadline(i) {
        break;
      }
      self.sub_ms.swap(i, parent);
      self.heap_sync_idx(i);
      self.heap_sync_idx(parent);
      i = parent;
    }
  }

  /// Restores the heap order by moving slot `i` down.
  fn sift_down(&mut self, mut i: usize) {
    let len = self.sub_ms.len();
    loop {
      let left = 2 * i + 1;
      if left >= len {
        return;
      }
      let right = left + 1;
      let child = if right < len && self.heap_deadline(right) < self.heap_deadline(left) {
        right
      } else {
        left
      };
      if self.heap_deadline(i) <= self.heap_deadline(child) {
        return;
      }
      self.sub_ms.swap(i, child);
      self.heap_sync_idx(i);
      self.heap_sync_idx(child);
      i = child;
    }
  }

  /// Restores the heap order around the already moved slot `i`.
  #[inline]
  fn repair(&mut self, i: usize) {
    if i > 0 && self.heap_deadline(i) < self.heap_deadline((i - 1) / 2) {
      self.sift_up(i);
    } else {
      self.sift_down(i);
    }
  }

  /// Removes heap slot `idx` and keeps the rest ordered.
  fn heap_remove(&mut self, idx: usize) {
    let last = self.sub_ms.len() - 1;
    // Move the tail into the hole and drop the removed node before repairing,
    // so the sift never sees the removed node as a live child.
    self.sub_ms.swap(idx, last);
    self.sub_ms.pop();
    if idx != last {
      self.heap_sync_idx(idx);
      self.repair(idx);
    }
  }

  /// Links `node` into the sub-tick heap in `O(log K)`.
  #[inline]
  fn insert_sub_ms(&mut self, node: NonNull<TimerNode>) {
    // SAFETY: the caller guarantees `node` is live, pinned, and unlinked.
    unsafe {
      node_slot_idx_set(node, SUB_MS_SLOT);
      node_heap_idx_set(node, self.sub_ms.len());
    }
    self.sub_ms.push(node);
    self.sift_up(self.sub_ms.len() - 1);
  }

  /// Removes the earliest sub-tick node from the heap.
  #[inline]
  fn pop_sub_ms(&mut self) -> Option<NonNull<TimerNode>> {
    let node = *self.sub_ms.first()?;
    self.heap_remove(0);
    Some(node)
  }

  /// Unlinks `node` from the sub-tick heap in `O(log K)`.
  fn remove_sub_ms(&mut self, node: NonNull<TimerNode>) {
    // SAFETY: the caller guarantees `node` is live and linked in this heap.
    let idx = unsafe { node_heap_idx(node) };
    self.heap_remove(idx);
    // SAFETY: the caller guarantees `node` is live.
    unsafe { node_slot_idx_set(node, UNLINKED) };
  }

  /// Computes the wheel tick for `deadline_ns` so sub-tick remainders cascade on the preceding tick.
  #[inline]
  fn wheel_tick_for(&self, deadline_ns: u64) -> u64 {
    let rel = deadline_ns.saturating_sub(self.origin_ns);
    if rel.is_multiple_of(self.tick_ns) {
      rel / self.tick_ns
    } else {
      (rel / self.tick_ns).max(self.elapsed_tick.saturating_add(1))
    }
  }

  /// Tick of a deadline on this wheel's own tick, rounded up.
  #[inline]
  const fn deadline_tick(&self, deadline_ns: u64) -> u64 {
    deadline_ns
      .saturating_sub(self.origin_ns)
      .div_ceil(self.tick_ns)
  }

  /// Tick of a clock reading on this wheel's own tick, rounded down.
  #[inline]
  const fn now_tick(&self, now_ns: u64) -> u64 {
    now_ns.saturating_sub(self.origin_ns) / self.tick_ns
  }

  /// Level that stores a node due at `when`, given the current `elapsed` tick.
  ///
  /// The level is the highest bit where `elapsed` and `when` differ, so a node
  /// stays reachable with one bitmap query per level.
  #[inline]
  fn level_for(elapsed: u64, when: u64) -> usize {
    let masked = (elapsed ^ when) | SLOT_MASK;
    if masked >= WHEEL_SPAN {
      return LEVEL_CNT - 1;
    }
    (masked.ilog2() as usize) / BIT_PER_LEVEL
  }

  /// Slot index of `when` inside `level`.
  #[inline]
  fn slot_for(when: u64, level: usize) -> usize {
    ((when >> (level * BIT_PER_LEVEL)) & SLOT_MASK) as usize
  }

  /// Links `node` into the slot that covers `deadline_tick`.
  ///
  /// A tick beyond the wheel span is clamped into the last slot cycle, so the
  /// node replays on later turns instead of falling out of the wheel.
  fn insert_node(&mut self, node: NonNull<TimerNode>, deadline_tick: u64) {
    let placed = deadline_tick.min(self.elapsed_tick.saturating_add(WHEEL_SPAN - 1));
    let level = Self::level_for(self.elapsed_tick, placed);
    let slot = Self::slot_for(placed, level);
    let flat = level * SLOT_PER_LEVEL + slot;
    // SAFETY: the caller guarantees `node` is live, and the index is a plain
    // `Cell` write.
    unsafe { node_slot_idx_set(node, flat as u16) };
    // SAFETY: `node` is pinned and unlinked, so linking it only rewires raw
    // pointers into the slot list.
    unsafe { self.slot_li[flat].push_back(node) };
    self.occupied[level] |= 1u64 << slot;
  }

  /// Earliest expiration of one occupied level, given the current `elapsed` tick.
  ///
  /// `mask` must be the occupied bitmap of `level` and therefore non-zero, so
  /// the rotate-and-scan always finds a set bit.
  #[inline]
  fn expiration_in_level(elapsed: u64, level: usize, mask: u64) -> Expiration {
    let shift = level * BIT_PER_LEVEL;
    let cur_slot = ((elapsed >> shift) & SLOT_MASK) as u32;
    let start = (cur_slot + 1) & SLOT_MASK as u32;
    let offset = mask.rotate_right(start).trailing_zeros();
    let slot = ((start + offset) & SLOT_MASK as u32) as usize;
    let level_range = 1u64 << ((level + 1) * BIT_PER_LEVEL);
    let slot_range = 1u64 << shift;
    let level_start = elapsed & !(level_range - 1);
    let mut deadline = level_start + (slot as u64) * slot_range;
    if deadline <= elapsed && level == LEVEL_CNT - 1 {
      // An insertion may clamp past the 2^24 boundary, so its last-level slot
      // index wraps behind the cursor. That occurrence belongs to the next
      // level turn, one full `level_range` later.
      deadline = deadline.saturating_add(level_range);
    }
    // Every finer slot behind the cursor was cascaded already, so the next slot
    // to process always lies strictly ahead of the cursor.
    debug_assert!(deadline > elapsed);
    Expiration {
      level,
      slot,
      deadline,
    }
  }

  /// Slot that must be processed next, ignoring every empty slot in O(1).
  pub(crate) fn next_expiration(&self) -> Option<Expiration> {
    self
      .occupied
      .iter()
      .enumerate()
      .filter(|&(_, mask)| *mask != 0)
      .map(|(level, &mask)| Self::expiration_in_level(self.elapsed_tick, level, mask))
      .min_by_key(|exp| exp.deadline)
  }

  /// Visits every occupied flat slot index of `occupied` in ascending order.
  ///
  /// Clearing one bit per step keeps a sparse wheel proportional to its occupied
  /// slots instead of its 256 resident slots.
  #[inline]
  fn for_each_occupied(occupied: [u64; LEVEL_CNT], mut visit: impl FnMut(usize)) {
    for (level, mask) in occupied.into_iter().enumerate() {
      let mut bit_mask = mask;
      while bit_mask != 0 {
        let slot = bit_mask.trailing_zeros() as usize;
        bit_mask &= bit_mask - 1;
        visit(level * SLOT_PER_LEVEL + slot);
      }
    }
  }

  /// Absolute nanosecond deadline of the next slot or sub-tick timer to process.
  #[inline]
  pub fn next_deadline_ns(&self) -> Option<u64> {
    self.next_ns.get()
  }

  /// Recomputes the earliest absolute deadline across the wheel and the lane.
  fn compute_next(&self) -> Option<u64> {
    let wheel = self.next_expiration().map(|exp| {
      self
        .origin_ns
        .saturating_add(exp.deadline.saturating_mul(self.tick_ns))
    });
    let sub_ms = self.sub_ms.first().map(|&node| {
      // SAFETY: heap slots only hold live pinned nodes.
      unsafe { node_deadline_ns(node) }
    });
    match (wheel, sub_ms) {
      (Some(a), Some(b)) => Some(a.min(b)),
      (a, b) => a.or(b),
    }
  }

  /// Refreshes the cached next deadline after a mutation.
  #[inline]
  fn refresh_next(&self) {
    self.next_ns.set(self.compute_next());
  }

  /// Links `node` under the owned `waker`, or fires it when already due.
  ///
  /// Returns whether the node was armed and the waker it previously stored; the
  /// caller must drop that waker outside the wheel borrow. On the already-due
  /// path the owned waker is stored in the node and released later by its owner,
  /// never while a caller holds the wheel borrow.
  ///
  /// # Safety
  ///
  /// `node` must point to a pinned node that is not linked in any wheel.
  pub unsafe fn arm(&mut self, node: NonNull<TimerNode>, waker: Waker) -> (bool, Option<Waker>) {
    // SAFETY: the caller guarantees `node` is live.
    let deadline_ns = unsafe { node_deadline_ns(node) };
    if deadline_ns <= self.now_ns {
      // SAFETY: the caller guarantees `node` is live and outside every wheel.
      unsafe { node_mark_fired_immediate(node) };
      // SAFETY: the caller guarantees `node` is live.
      return (false, unsafe { node_replace_waker(node, Some(waker)) });
    }
    // SAFETY: the caller guarantees `node` is live.
    unsafe { node_fired_set(node, false) };
    // SAFETY: the caller guarantees `node` is live.
    let old = unsafe { node_replace_waker(node, Some(waker)) };
    if deadline_ns.saturating_sub(self.now_ns) < self.tick_ns {
      self.insert_sub_ms(node);
    } else {
      let tick = self.wheel_tick_for(deadline_ns);
      self.insert_node(node, tick);
    }
    self.refresh_next();
    (true, old)
  }

  /// Unlinks `node` from its slot in constant time.
  ///
  /// Returns the stored waker so the caller can drop it outside the wheel
  /// borrow. The fired flag is left untouched, so a cancelled wait is simply
  /// forgotten instead of being marked complete.
  ///
  /// # Safety
  ///
  /// `node` must point to a pinned node whose slot index is either `UNLINKED`,
  /// `SUB_MS_SLOT`, or the slot this wheel linked it into.
  pub unsafe fn disarm(&mut self, node: NonNull<TimerNode>) -> Option<Waker> {
    // SAFETY: the caller guarantees `node` is live.
    let flat = unsafe { node_slot_idx(node) };
    if flat == UNLINKED {
      // SAFETY: the caller guarantees `node` is live.
      return unsafe { node_take_waker(node) };
    }
    if flat == SUB_MS_SLOT {
      self.remove_sub_ms(node);
      self.refresh_next();
      // SAFETY: the caller guarantees `node` is live.
      return unsafe { node_take_waker(node) };
    }
    let flat = flat as usize;
    let level = flat / SLOT_PER_LEVEL;
    let slot = flat % SLOT_PER_LEVEL;
    // SAFETY: `flat` names the slot this wheel linked `node` into, and the node
    // stays pinned for the whole removal.
    unsafe { self.slot_li[flat].remove(node) };
    if self.slot_li[flat].is_empty() {
      self.occupied[level] &= !(1u64 << slot);
    }
    // SAFETY: the caller guarantees `node` is live.
    unsafe { node_slot_idx_set(node, UNLINKED) };
    self.refresh_next();
    // SAFETY: the caller guarantees `node` is live.
    unsafe { node_take_waker(node) }
  }
}

mod advance;
pub use advance::TimerStat;
