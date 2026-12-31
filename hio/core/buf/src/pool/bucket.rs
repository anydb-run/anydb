//! Class buckets, arenas and shared pool state.

use alloc::vec::Vec;
use core::{alloc::Layout, mem::take};

use hio_trait::{BitDir, EwmaWatermark};

use super::{buf::PooledShared, *};
use crate::{ALIGN_4K, sys};

/// Upper bound on cached `freeze` headers retained per pool.
const FREE_HDR_CAP: usize = 256;

#[derive(Debug)]
/// One mapped arena.
pub(super) struct ArenaSlot {
  /// Base of the mapping, or null once the arena was released.
  ptr: *mut u8,
  /// Bit `i` set when block `i` is free.
  free_mask: u64,
  /// Bit `i` set when free block `i` may hold uninitialized bytes after an
  /// exclusive `&mut [MaybeUninit<u8>]` view was handed out.
  dirty_uninit_mask: u64,
  /// Consecutive ticks this arena spent completely idle.
  idle_tick: u32,
  /// Whether the resident pages were already dropped in place.
  discarded: bool,
}

/// Address of block `slot_idx` inside the arena mapped at `base`.
///
/// # Safety
///
/// `base` must address a live arena of `class.arena_byte_len()` bytes and
/// `slot_idx` must stay below the block count of that class.
#[inline]
unsafe fn block_ptr(base: *mut u8, slot_idx: usize, block_size: usize) -> *mut u8 {
  // SAFETY: the caller keeps the arena alive and the block index stays inside
  // it, so the offset lands on the first byte of that block.
  unsafe { base.add(slot_idx * block_size) }
}

/// Arena state of one size class.
#[derive(Debug)]
pub(super) struct ClassBucket {
  /// Arenas in index order; a released arena keeps a null base.
  pub(super) arena_li: Vec<ArenaSlot>,
  /// Bit `1` when the arena has at least one free block, with the first word
  /// inlined so the common claim never loads a heap word.
  pub(super) avail: BitDir,
  /// Bit `1` when the arena holds no mapping.
  vacant: BitDir,
  /// Blocks owned by live buffers.
  pub(super) live_block_cnt: usize,
  /// Smoothed high-water mark of the live block count.
  watermark: EwmaWatermark,
  /// Arenas currently mapped.
  pub(super) live_arena_cnt: usize,
}

impl ClassBucket {
  /// Creates a class with no arena.
  pub(super) fn new() -> Self {
    Self {
      arena_li: Vec::new(),
      avail: BitDir::new(),
      vacant: BitDir::new(),
      live_block_cnt: 0,
      watermark: EwmaWatermark::new(),
      live_arena_cnt: 0,
    }
  }

  /// Claims the lowest free block of `class`.
  #[inline]
  pub(super) fn take_block(&mut self, class: SizeClass) -> (NonNull<u8>, u32, u8, bool) {
    let arena_idx = match self.avail.lowest() {
      Some(arena_idx) => arena_idx,
      None => self.open_arena(class),
    };
    debug_assert!(
      arena_idx < self.arena_li.len(),
      "an avail bit names a missing arena"
    );
    debug_assert!(
      u32::try_from(arena_idx).is_ok(),
      "arena index overflows u32"
    );
    // SAFETY: an available bit is cleared exactly when its arena runs out of
    // free blocks or is released, and `open_arena` returns the entry it just
    // appended or reopened, so the index stays inside `arena_li`.
    let (base, slot_idx, exhausted, maybe_uninit, was_discarded) = {
      // SAFETY: an available bit names an arena inside the directory, and this
      // `&mut self` borrow excludes every other access to it.
      let arena = unsafe { self.arena_li.get_unchecked_mut(arena_idx) };
      debug_assert!(arena.free_mask != 0, "an available arena has no free block");
      let slot_idx = arena.free_mask.trailing_zeros() as u8;
      let bit = 1u64 << slot_idx;
      let maybe_uninit = (arena.dirty_uninit_mask & bit) != 0;
      arena.free_mask &= !bit;
      arena.dirty_uninit_mask &= !bit;
      arena.idle_tick = 0;
      let was_discarded = take(&mut arena.discarded);
      (
        arena.ptr,
        slot_idx,
        arena.free_mask == 0,
        maybe_uninit,
        was_discarded,
      )
    };
    if was_discarded {
      // SAFETY: `base` addresses the live mapping of `class.arena_byte_len()`
      // bytes previously offered by `trim`, and the caller is about to reuse it.
      let _ = unsafe { sys::reuse_chunk(base, class.arena_byte_len()) };
    }
    if exhausted {
      self.avail.clear(arena_idx);
    }
    self.live_block_cnt += 1;
    self.watermark.note(self.live_block_cnt);
    // SAFETY: the arena is a live mapping of `class.arena_byte_len()` bytes and
    // `slot_idx` names one block inside it.
    let ptr = unsafe { block_ptr(base, slot_idx as usize, class.block_size()) };
    // SAFETY: an arena block is a real mapping address, so the pointer is never
    // null, and `open_arena` rejects every index that does not fit `u32`.
    let block = unsafe { NonNull::new_unchecked(ptr) };
    (block, arena_idx as u32, slot_idx, maybe_uninit)
  }

  /// Maps a fresh arena, reusing a released directory entry when possible.
  ///
  /// This is the slow path of [`ClassBucket::take_block`]: it maps memory, so it
  /// stays out of line.
  #[cold]
  #[inline(never)]
  pub(super) fn open_arena(&mut self, class: SizeClass) -> usize {
    let byte_len = class.arena_byte_len();
    // SAFETY: every `SizeClass::arena_byte_len` is a non-zero power-of-two
    // multiple of `ALIGN_4K` well within `isize::MAX`.
    let layout = unsafe { Layout::from_size_align_unchecked(byte_len, ALIGN_4K) };
    // SAFETY: `layout.size()` is non-zero for every `SizeClass`.
    let ptr = unsafe { sys::alloc_chunk(layout) };
    let arena = ArenaSlot {
      ptr,
      free_mask: class.full_mask(),
      dirty_uninit_mask: 0,
      idle_tick: 0,
      discarded: false,
    };
    self.live_arena_cnt += 1;
    if let Some(idx) = self.vacant.lowest() {
      self.arena_li[idx] = arena;
      self.vacant.clear(idx);
      self.avail.set(idx);
      return idx;
    }
    let idx = self.arena_li.len();
    // A block carries its arena index as `u32`, so reject a directory that
    // cannot be addressed that way. Opening an arena maps memory, so this check
    // stays off the hot path.
    assert!(u32::try_from(idx).is_ok(), "arena index overflows u32");
    self.arena_li.push(arena);
    self.avail.set(idx);
    idx
  }

  /// Drops trailing released entries so the directory shrinks with the class.
  pub(super) fn trim_tail(&mut self) {
    while self
      .arena_li
      .last()
      .is_some_and(|arena| arena.ptr.is_null())
    {
      self.arena_li.pop();
    }
    let arena_cnt = self.arena_li.len();
    self.avail.clear_from(arena_cnt);
    self.vacant.clear_from(arena_cnt);
  }

  /// Unmaps arena `idx` and clears its directory bits.
  ///
  /// Returns `false` when the entry already held no mapping. Every release path
  /// goes through this helper, so the bitmap bookkeeping and the unmapping stay
  /// in one place.
  pub(super) fn unmap_arena(&mut self, class: SizeClass, idx: usize) -> bool {
    let base = {
      let arena = &mut self.arena_li[idx];
      let base = take(&mut arena.ptr);
      if base.is_null() {
        return false;
      }
      arena.free_mask = 0;
      arena.dirty_uninit_mask = 0;
      arena.idle_tick = 0;
      arena.discarded = false;
      base
    };
    self.live_arena_cnt -= 1;
    self.avail.clear(idx);
    self.vacant.set(idx);
    // SAFETY: no block of the arena is live and no owner refers to the mapping;
    // the entry is nulled before the memory goes away.
    unsafe { sys::free_chunk(base, class.arena_byte_len()) };
    true
  }

  /// Unmaps every completely idle arena and returns how many were released.
  pub(super) fn retire_idle(&mut self, class: SizeClass) -> usize {
    let full_mask = class.full_mask();
    let mut retired_cnt = 0;
    for idx in 0..self.arena_li.len() {
      let arena = &self.arena_li[idx];
      if arena.ptr.is_null() || arena.free_mask != full_mask {
        continue;
      }
      if self.unmap_arena(class, idx) {
        retired_cnt += 1;
      }
    }
    self.trim_tail();
    retired_cnt
  }

  /// Updates the high-water estimate and reclaims idle arenas.
  pub(super) fn trim(&mut self, class: SizeClass, cfg: PoolCfg, now_ns: u64) -> usize {
    let target_block = self.watermark.observe(self.live_block_cnt, now_ns);
    let keep_arena = Self::keep_arena_for(target_block, class, cfg);
    let full_mask = class.full_mask();
    let byte_len = class.arena_byte_len();
    let idle_tick_min = cfg.idle_tick_min();
    let mut reclaimed_cnt = 0;
    for idx in (0..self.arena_li.len()).rev() {
      {
        let arena = &mut self.arena_li[idx];
        if arena.ptr.is_null() {
          continue;
        }
        if arena.free_mask != full_mask {
          arena.idle_tick = 0;
          arena.discarded = false;
          continue;
        }
        arena.idle_tick = arena.idle_tick.saturating_add(1);
        if arena.idle_tick < idle_tick_min {
          continue;
        }
        if self.live_arena_cnt <= keep_arena {
          if !arena.discarded {
            let base = arena.ptr;
            // SAFETY: every block is free, so no live data depends on the range
            // and dropping its resident pages keeps the mapping usable. A
            // rejected hint leaves the flag clear so the next tick retries it.
            arena.discarded = unsafe { sys::discard_chunk(base, byte_len) };
          }
          continue;
        }
      }
      if self.unmap_arena(class, idx) {
        reclaimed_cnt += 1;
      }
    }
    self.trim_tail();
    reclaimed_cnt
  }

  /// Whether an idle pass could release one arena of `class`.
  ///
  /// A pass only touches an arena whose blocks are all free. Such an arena is
  /// either still resident and gets its pages dropped, or it was already
  /// discarded and only a pass above the keep floor can still unmap it. An
  /// arena holding one live block is never touched, so a pool in steady use
  /// reports nothing to reclaim.
  ///
  /// The floor uses [`EwmaWatermark::steady_target`], which reads the estimate
  /// without folding a new sample, so a headroom arena kept for steady use and
  /// already discarded no longer keeps a reclaim timer awake.
  pub(super) fn has_idle_arena(&self, class: SizeClass, cfg: PoolCfg) -> bool {
    let full_mask = class.full_mask();
    let keep_arena = Self::keep_arena_for(
      self.watermark.steady_target(self.live_block_cnt),
      class,
      cfg,
    );
    let above_floor = self.live_arena_cnt > keep_arena;
    self.arena_li.iter().any(|arena| {
      !arena.ptr.is_null() && arena.free_mask == full_mask && (!arena.discarded || above_floor)
    })
  }

  /// Arenas the class keeps resident for `target_block` live blocks.
  #[inline]
  fn keep_arena_for(target_block: usize, class: SizeClass, cfg: PoolCfg) -> usize {
    target_block
      .div_ceil(class.block_per_arena())
      .max(cfg.min_keep_arena())
  }
}

/// Shared state behind every [`BufPool`] handle and [`PooledBuf`].
///
/// `#[repr(C)]` pins the declaration order so `handle_cnt` and the leading
/// fields of `bucket_li[0]` stay in one cache line inside the `Rc` allocation.
#[repr(C)]
#[derive(Debug)]
pub(super) struct PoolInner {
  /// Handles that still point at this pool.
  ///
  /// Kept first so a release reads it from the same cache line as the `Rc`
  /// counters and the leading fields of `bucket_li[0]`.
  pub(super) handle_cnt: Cell<usize>,
  /// Trimming policy.
  pub(super) cfg: PoolCfg,
  /// One bucket per [`SizeClass`], indexed by `class as usize`.
  ///
  /// The value is `!Send + !Sync`, so the cell is only reached from the owning
  /// thread, and every exclusive borrow ends inside the call that took it.
  pub(super) bucket_li: [UnsafeCell<ClassBucket>; CLASS_CNT],
  /// Cached `freeze` headers, reused before allocating a new one.
  ///
  /// Kept last so it never pushes `bucket_li[0]` past the hot cache line. The
  /// cell is reached only from the owning thread, like the bucket cells.
  pub(super) free_hdr_li: UnsafeCell<Vec<NonNull<PooledShared>>>,
  /// Marks the value as neither `Send` nor `Sync`.
  pub(super) _not_send: PhantomData<*mut ()>,
}

const _: () = assert!(offset_of!(PoolInner, handle_cnt) == 0);
const _: () =
  assert!(offset_of!(PoolInner, bucket_li) == size_of::<Cell<usize>>() + size_of::<PoolCfg>());

impl PoolInner {
  /// Raw pointer to the cell holding one class bucket.
  ///
  /// `PoolInner` is `!Send + !Sync`, so only the owning thread ever reaches
  /// it; callers turn the pointer into a reference for one call and drop it
  /// before borrowing the same class again, so a borrow never overlaps or
  /// re-enters.
  #[inline]
  pub(super) fn bucket_ptr(&self, class: SizeClass) -> *mut ClassBucket {
    self.bucket_li[class as usize].get()
  }

  /// Returns a cached `freeze` header, or allocates one when the cache is empty.
  #[inline]
  pub(super) fn take_shared(&self) -> NonNull<PooledShared> {
    // SAFETY: `PoolInner` is `!Send + !Sync`, so this cache is reached only
    // from the owning thread and the borrow ends before the method returns.
    let free = unsafe { &mut *self.free_hdr_li.get() };
    if let Some(hdr) = free.pop() {
      return hdr;
    }
    let boxed: Box<MaybeUninit<PooledShared>> = Box::new_uninit();
    // SAFETY: `Box::into_raw` never returns a null pointer.
    unsafe { NonNull::new_unchecked(Box::into_raw(boxed).cast::<PooledShared>()) }
  }

  /// Caches a header whose last frozen owner returned it, freeing overflow past
  /// [`FREE_HDR_CAP`].
  ///
  /// A dead pool already released its cache when the last handle vanished, so a
  /// header returning afterwards is freed instead of re-growing the cache.
  #[inline]
  pub(super) fn recycle_shared(&self, hdr: NonNull<PooledShared>) {
    if self.handle_cnt.get() == 0 {
      free_shared(hdr);
      return;
    }
    // SAFETY: `PoolInner` is `!Send + !Sync`, so the push is the only access and
    // the borrow ends before the method returns.
    let free = unsafe { &mut *self.free_hdr_li.get() };
    if free.len() >= FREE_HDR_CAP {
      free_shared(hdr);
      return;
    }
    free.push(hdr);
  }

  /// Claims one block of `class`.
  #[inline]
  pub(super) fn take_block(&self, class: SizeClass) -> (NonNull<u8>, u32, u8, bool) {
    // SAFETY: `PoolInner` is `!Send + !Sync`, so no other borrow exists on this
    // thread or any other. `ClassBucket::take_block` never calls external user
    // code and never drops an opaque user value, and it ends the borrow before
    // returning.
    unsafe { &mut *self.bucket_ptr(class) }.take_block(class)
  }

  /// Returns one block and unmaps its arena when the pool is already gone.
  #[inline]
  pub(super) fn release_block(
    &self,
    class: SizeClass,
    arena_idx: u32,
    slot_idx: u8,
    maybe_uninit: bool,
  ) {
    // Read the handle count first: it shares the hot cache line with the `Rc`
    // counters. With no handle left to rent a block and this return leaving
    // the whole arena free, the arena is unmapped below; otherwise only the
    // free bitmap is updated.
    let handle_gone = self.handle_cnt.get() == 0;
    // SAFETY: `PoolInner` is `!Send + !Sync`, so no other borrow exists. The
    // bucket work below never calls external user code and never drops an
    // opaque user value, so the borrow cannot re-enter, and it ends before this
    // method returns.
    let bucket = unsafe { &mut *self.bucket_ptr(class) };
    let idx = arena_idx as usize;
    let (was_empty, idle) = {
      // SAFETY: a live block keeps its arena listed and mapped, and `PooledBuf`
      // holds an `Rc<PoolInner>`, so the pool outlives the block and `idx`
      // names a live entry. `PoolInner` is `!Send + !Sync`, so this is the only
      // borrow.
      let arena = unsafe { bucket.arena_li.get_unchecked_mut(idx) };
      debug_assert!(!arena.ptr.is_null(), "a live block keeps its arena mapped");
      let free_mask = arena.free_mask;
      let was_empty = free_mask == 0;
      arena.free_mask = free_mask | 1u64 << slot_idx;
      arena.dirty_uninit_mask |= u64::from(maybe_uninit) << slot_idx;
      arena.discarded = false;
      let idle = handle_gone && arena.free_mask == class.full_mask();
      (was_empty, idle)
    };
    bucket.live_block_cnt -= 1;
    // An arena that already had free blocks keeps its available bit set, so the
    // common return writes no bitmap word at all.
    if was_empty {
      bucket.avail.set(idx);
    }
    if idle {
      release_idle_arena(bucket, class, idx);
    }
  }
}

/// Unmaps an arena whose last block returned after every pool handle vanished.
#[cold]
#[inline(never)]
fn release_idle_arena(bucket: &mut ClassBucket, class: SizeClass, idx: usize) {
  // The last handle is gone and this arena is completely idle, so nothing can
  // ever reach it again: release the mapping instead of caching it.
  if bucket.unmap_arena(class, idx) {
    bucket.trim_tail();
  }
}

impl ReclaimHook for PoolInner {
  #[inline]
  fn on_reclaim(&self, now_ns: u64) {
    let _ = self.trim_idle_rss(now_ns);
  }

  #[inline]
  fn has_reclaim(&self) -> bool {
    CLASS_LI.iter().any(|&class| {
      // SAFETY: `PoolInner` is `!Send + !Sync`, so no other borrow exists, and
      // the shared borrow ends before the method returns.
      unsafe { &*self.bucket_ptr(class) }.has_idle_arena(class, self.cfg)
    })
  }
}

impl PoolInner {
  /// Releases idle arenas across every class and returns how many mappings
  /// were unmapped.
  pub(super) fn trim_idle_rss(&self, now_ns: u64) -> usize {
    let mut reclaimed_cnt = 0;
    for class in CLASS_LI {
      // SAFETY: `PoolInner` is `!Send + !Sync`, so no other borrow exists.
      // `ClassBucket::trim` never calls external user code and never drops an
      // opaque user value, and it ends the borrow before returning.
      let bucket = unsafe { &mut *self.bucket_ptr(class) };
      reclaimed_cnt += bucket.trim(class, self.cfg, now_ns);
    }
    // Cached headers are pure slack while the pool is idle, so an idle pass
    // returns them to the allocator with the arenas.
    self.release_shared_cache();
    reclaimed_cnt
  }

  /// Releases every cached `freeze` header.
  pub(super) fn release_shared_cache(&self) {
    // SAFETY: `PoolInner` is `!Send + !Sync`, so this single-core cache is only
    // reached from the owning thread and the borrow ends before the return.
    let free = unsafe { &mut *self.free_hdr_li.get() };
    for hdr in free.drain(..) {
      free_shared(hdr);
    }
    free.shrink_to_fit();
  }
}

/// Releases one cached `freeze` header allocation.
fn free_shared(hdr: NonNull<PooledShared>) {
  // SAFETY: every cached header came from `Box::new_uninit` and its last owner
  // returned it, so no destructor may run and the box is dropped exactly once.
  drop(unsafe { Box::from_raw(hdr.as_ptr().cast::<MaybeUninit<PooledShared>>()) });
}

impl Drop for PoolInner {
  fn drop(&mut self) {
    for class in CLASS_LI {
      let bucket = self.bucket_li[class as usize].get_mut();
      for idx in 0..bucket.arena_li.len() {
        // Every remaining mapping is owned by this value: the last handle and
        // the last buffer are gone.
        bucket.unmap_arena(class, idx);
      }
    }
    for hdr in self.free_hdr_li.get_mut().drain(..) {
      free_shared(hdr);
    }
  }
}
