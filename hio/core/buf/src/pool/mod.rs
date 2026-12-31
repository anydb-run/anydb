//! Five-size-class page-aligned arena buffer pool.
//!
//! Every size class owns whole page-aligned chunks mapped straight from the
//! kernel, and a `u64` free bitmap per chunk hands a block out or takes it back
//! with two bit operations and no atomic instruction. A [`PooledBuf`] never
//! exposes its whole chunk as one slice, so two buffers of the same chunk stay
//! independent allocations to Tree Borrows.
//!
//! [`BufPool::trim_idle_rss`] follows the high-water mark of each class with an
//! exponentially weighted moving average. A chunk that stayed completely idle
//! for enough low-frequency ticks is either unmapped (`munmap`,
//! `VirtualFree`) or, when the class must keep chunks, has its resident pages
//! dropped in place (`madvise`, `MEM_RESET`), so a burst of connections does not
//! pin the resident set at its historical peak.

use alloc::{
  boxed::Box,
  rc::{Rc, Weak},
  vec::Vec,
};
use core::{
  array,
  cell::{Cell, UnsafeCell},
  fmt::{self, Debug, Formatter},
  marker::PhantomData,
  mem::{ManuallyDrop, MaybeUninit, offset_of, size_of},
  ptr::{self, NonNull},
  slice::{from_raw_parts, from_raw_parts_mut},
};

use hio_trait::{IoBuf, IoBufMut, ReclaimHook, SetLen};

use crate::{LocalBuf, local::RcShared};

mod bucket;
mod buf;

use bucket::{ClassBucket, PoolInner};
pub use buf::PooledBuf;

/// Number of size classes.
pub const CLASS_CNT: usize = 5;

/// Every size class in ascending order, indexed by `class as usize`.
const CLASS_LI: [SizeClass; CLASS_CNT] = [
  SizeClass::K1,
  SizeClass::K2,
  SizeClass::K4,
  SizeClass::K16,
  SizeClass::K64,
];

/// One block size served by the pool.
///
/// Blocks of a class share one size, so a returned block always fits the slot
/// it came from regardless of which buffer allocated it.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SizeClass {
  /// 1 KB blocks.
  K1 = 0,
  /// 2 KB blocks, sized for an Ethernet frame plus protocol headers.
  K2 = 1,
  /// 4 KB blocks.
  K4 = 2,
  /// 16 KB blocks.
  K16 = 3,
  /// 64 KB blocks.
  K64 = 4,
}

impl SizeClass {
  /// Bytes handed out per block.
  #[inline]
  pub const fn block_size(self) -> usize {
    match self {
      Self::K1 => 1024,
      Self::K2 => 2048,
      Self::K4 => 4096,
      Self::K16 => 16384,
      Self::K64 => 65536,
    }
  }

  /// Blocks carved out of one arena.
  #[inline]
  pub const fn block_per_arena(self) -> usize {
    match self {
      Self::K1 | Self::K2 | Self::K4 => 64,
      Self::K16 => 32,
      Self::K64 => 16,
    }
  }

  /// Bytes mapped per arena, always a whole number of 4 KB pages.
  #[inline]
  pub const fn arena_byte_len(self) -> usize {
    self.block_size() * self.block_per_arena()
  }

  /// Bit word whose set bits name the free blocks of a completely idle arena.
  #[inline]
  const fn full_mask(self) -> u64 {
    let cnt = self.block_per_arena();
    if cnt >= u64::BITS as usize {
      u64::MAX
    } else {
      (1u64 << cnt) - 1
    }
  }

  /// Smallest class that can hold `size` bytes.
  ///
  /// Returns `None` for a zero payload and for one larger than the biggest
  /// block, so the caller decides how to serve it.
  #[inline]
  pub const fn for_size(size: usize) -> Option<Self> {
    let class = if size == 0 {
      return None;
    } else if size <= Self::K1.block_size() {
      Self::K1
    } else if size <= Self::K2.block_size() {
      Self::K2
    } else if size <= Self::K4.block_size() {
      Self::K4
    } else if size <= Self::K16.block_size() {
      Self::K16
    } else if size <= Self::K64.block_size() {
      Self::K64
    } else {
      return None;
    };
    Some(class)
  }

  /// Smallest class that serves a `FIONREAD` byte hint.
  ///
  /// A zero hint keeps the smallest class and a hint beyond the largest block
  /// clamps to it; a managed receive still reports the real byte count.
  #[inline]
  pub const fn for_hint(hint: usize) -> Self {
    match Self::for_size(hint) {
      Some(class) => class,
      None if hint == 0 => Self::K1,
      None => Self::K64,
    }
  }
}

/// Policy of one [`BufPool`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolCfg {
  /// Arenas of a class that trimming never unmaps.
  min_keep_arena: usize,
  /// Consecutive idle ticks required before a class is trimmed.
  idle_tick_min: u32,
}

impl PoolCfg {
  /// Default policy: release every idle arena and trim after two idle ticks.
  #[inline]
  pub const fn new() -> Self {
    Self {
      min_keep_arena: 0,
      idle_tick_min: 2,
    }
  }

  /// Sets the number of arenas each class keeps mapped while idle.
  #[inline]
  pub const fn with_min_keep_arena(mut self, min: usize) -> Self {
    self.min_keep_arena = min;
    self
  }

  /// Sets the idle ticks a class must spend before trimming.
  #[inline]
  pub const fn with_idle_tick_min(mut self, min: u32) -> Self {
    self.idle_tick_min = min;
    self
  }

  /// Arenas of a class that trimming never unmaps.
  #[inline]
  pub const fn min_keep_arena(&self) -> usize {
    self.min_keep_arena
  }

  /// Consecutive idle ticks required before a class is trimmed.
  #[inline]
  pub const fn idle_tick_min(&self) -> u32 {
    self.idle_tick_min
  }
}

impl Default for PoolCfg {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Handle to one five-class arena pool.
///
/// The pool is a single-core owner: the value is `!Send + !Sync`, and every
/// buffer it hands out carries a reference to the shared state, so a buffer may
/// outlive every handle and still return its block.
#[derive(Debug)]
pub struct BufPool {
  /// Shared state also referenced by every live buffer.
  inner: Rc<PoolInner>,
}

impl BufPool {
  /// Creates a pool with the default policy.
  #[inline]
  pub fn new() -> Self {
    Self::with_cfg(PoolCfg::new())
  }

  /// Creates a pool with an explicit policy.
  pub fn with_cfg(cfg: PoolCfg) -> Self {
    Self {
      inner: Rc::new(PoolInner {
        handle_cnt: Cell::new(1),
        cfg,
        free_hdr_li: UnsafeCell::new(Vec::new()),
        bucket_li: array::from_fn(|_| UnsafeCell::new(ClassBucket::new())),
        _not_send: PhantomData,
      }),
    }
  }

  /// Trimming policy of this pool.
  #[inline]
  pub fn cfg(&self) -> PoolCfg {
    self.inner.cfg
  }

  /// White-box probe observing pool lifetime and cached header count.
  #[cfg(feature = "test-support")]
  #[doc(hidden)]
  #[inline]
  pub fn __probe(&self) -> __PoolProbe {
    __PoolProbe(Rc::downgrade(&self.inner))
  }

  /// Borrows one block of `class` with a zero visible length.
  #[inline]
  pub fn alloc(&self, class: SizeClass) -> PooledBuf {
    let pool = Rc::clone(&self.inner);
    let (ptr, arena_idx, slot_idx, maybe_uninit) = pool.take_block(class);
    PooledBuf::new(ptr, pool, class, arena_idx, slot_idx, maybe_uninit)
  }

  /// Borrows the smallest block that holds `size` bytes.
  ///
  /// Returns `None` for a zero payload or one beyond the biggest block.
  #[inline]
  pub fn alloc_for(&self, size: usize) -> Option<PooledBuf> {
    SizeClass::for_size(size).map(|class| self.alloc(class))
  }

  /// Releases idle arenas and returns how many mappings were unmapped.
  ///
  /// `now_ns` is a monotonic nanosecond reading; the estimate only compares it
  /// with the previous tick's reading, so the origin does not matter.
  pub fn trim_idle_rss(&self, now_ns: u64) -> usize {
    self.inner.trim_idle_rss(now_ns)
  }

  /// Weak reclaim hook bound to the shared pool state.
  ///
  /// The hook stays live for as long as any [`BufPool`] handle or pooled buffer
  /// exists, so a driver can register it without keeping a second
  /// `Rc<BufPool>` allocation alive just for the `Weak`.
  #[inline]
  pub fn reclaim_weak(&self) -> Weak<dyn ReclaimHook> {
    Rc::downgrade(&self.inner) as Weak<dyn ReclaimHook>
  }

  /// Blocks of `class` currently owned by a buffer.
  #[inline]
  pub fn live_block_cnt(&self, class: SizeClass) -> usize {
    // SAFETY: `PoolInner` is `!Send + !Sync`, so no other borrow exists, and
    // this shared borrow of pool-owned state ends before the method returns.
    unsafe { &*self.inner.bucket_ptr(class) }.live_block_cnt
  }

  /// Blocks currently owned by a buffer across every size class.
  ///
  /// Sums the per-class live counts, so a caller that accounts the resident
  /// pool sees one number instead of walking the classes itself.
  pub fn total_live_block_cnt(&self) -> usize {
    CLASS_LI
      .iter()
      .map(|&class| self.live_block_cnt(class))
      .sum()
  }

  /// Arenas of `class` currently mapped.
  #[inline]
  pub fn live_arena_cnt(&self, class: SizeClass) -> usize {
    // SAFETY: `PoolInner` is `!Send + !Sync`, so no other borrow exists, and
    // this shared borrow of pool-owned state ends before the method returns.
    unsafe { &*self.inner.bucket_ptr(class) }.live_arena_cnt
  }

  /// Arenas currently mapped across every class.
  pub fn total_arena_cnt(&self) -> usize {
    CLASS_LI
      .iter()
      .map(|&class| self.live_arena_cnt(class))
      .sum()
  }

  /// Bytes currently mapped across every class.
  pub fn mapped_byte_cnt(&self) -> usize {
    CLASS_LI
      .iter()
      .map(|&class| self.live_arena_cnt(class) * class.arena_byte_len())
      .sum()
  }
}

impl Clone for BufPool {
  fn clone(&self) -> Self {
    let cnt = self.inner.handle_cnt.get();
    self.inner.handle_cnt.set(cnt + 1);
    Self {
      inner: Rc::clone(&self.inner),
    }
  }
}

impl Default for BufPool {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl Drop for BufPool {
  fn drop(&mut self) {
    let cnt = self.inner.handle_cnt.get();
    debug_assert!(cnt > 0, "handle count underflows");
    let next = cnt - 1;
    self.inner.handle_cnt.set(next);
    if next != 0 {
      return;
    }
    // The pool itself is gone, so every completely idle arena is released at
    // once; a busy arena unmaps itself when its last buffer returns.
    for class in CLASS_LI {
      // SAFETY: `PoolInner` is `!Send + !Sync`, so no other borrow exists.
      // `ClassBucket::retire_idle` never calls external user code and never
      // drops an opaque user value, and it ends the borrow before returning.
      unsafe { &mut *self.inner.bucket_ptr(class) }.retire_idle(class);
    }
    // No handle can freeze again, so the cached headers no longer serve a hot
    // cycle.
    self.inner.release_shared_cache();
  }
}

impl ReclaimHook for BufPool {
  #[inline]
  fn on_reclaim(&self, now_ns: u64) {
    self.inner.on_reclaim(now_ns);
  }

  #[inline]
  fn has_reclaim(&self) -> bool {
    self.inner.has_reclaim()
  }
}

/// Weak observer for white-box header cache tests.
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub struct __PoolProbe(Weak<PoolInner>);

/// Strong handle keeping pool state alive during white-box inspection.
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub struct __PoolHold(Rc<PoolInner>);

#[cfg(feature = "test-support")]
impl __PoolProbe {
  /// Upgrades the probe if the pool state is still alive.
  pub fn upgrade(&self) -> Option<__PoolHold> {
    self.0.upgrade().map(__PoolHold)
  }
}

#[cfg(feature = "test-support")]
impl __PoolHold {
  /// Returns the live user handle count.
  pub fn handle_cnt(&self) -> usize {
    self.0.handle_cnt.get()
  }

  /// Returns the cached shared-header count.
  pub fn cached_hdr_cnt(&self) -> usize {
    // SAFETY: the pool is single-core, so no concurrent access exists.
    unsafe { (&*self.0.free_hdr_li.get()).len() }
  }
}
