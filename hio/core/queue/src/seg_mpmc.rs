//! Unbounded lock-free MPMC segmented queue with contiguous slots and 4-block spare reuse.
//!
//! Each slot carries its own `WRITE | READ | DESTROY` state word, the crossbeam
//! design: a producer publishes a value with `WRITE`, a consumer marks it `READ`,
//! and the last consumer of a block starts destruction, setting `DESTROY` on every
//! slot a straggler still owns so that straggler finishes the free. No thread table
//! and no process-wide `SYS_membarrier` pass is involved, and a fully read block is
//! handed back to a small spare pool without touching the allocator.
//!
//! Positions inside a block are lap sized and carry a `HAS_NEXT` bit in `head`:
//! while the current block is known to have a successor the consumer skips the
//! producer-owned `tail.index` read entirely, and only a block-boundary claim
//! re-derives the bit from the freshly installed link.

use alloc::boxed::Box;
use core::{
  cell::UnsafeCell,
  mem::{ManuallyDrop, MaybeUninit},
  ptr::{self, NonNull},
  sync::atomic::{AtomicPtr, AtomicU8, AtomicU64, Ordering},
};

use crate::{
  backoff::{Backoff, snooze_lazy, spin_lazy},
  pad::CachePad,
  raw::{MultiConsumer, MultiProducer, RawQueue, RawSelectQueue},
  seg_spare::{SpareBlock, SparePool},
};

/// Tickets one lap (block plus its boundary position) covers.
const LAP: usize = 64;
/// Values one block holds: the last lap position is the block boundary.
///
/// Crate-visible so token packers can statically bound the slot offset they
/// store in their own token bits.
pub(crate) const BLOCK_CAP: usize = LAP - 1;
/// Lower index bits reserved for the in-lap position.
const SHIFT: u32 = 1;
/// Low index bit set in `head` while the current block has a linked successor.
const HAS_NEXT: u64 = 1;
/// Index distance between two block bases.
const BLOCK_STRIDE: u64 = (LAP as u64) << SHIFT;
/// Mask of the bits one lap occupies inside an index, including `HAS_NEXT`.
const LAP_MASK_IDX: u64 = BLOCK_STRIDE - 1;
/// Mask of the in-lap ticket offset.
const LAP_OFF_MASK: u64 = (LAP as u64) - 1;
/// Index of the first block base; smaller indices mean "unallocated".
const INIT_BASE: u64 = BLOCK_STRIDE;
const BLOCK_CAP_U64: u64 = BLOCK_CAP as u64;
/// Ticket index step of one push or pop.
const STEP: u64 = 1 << SHIFT;
const SPARE_CAP: usize = 4;

/// A producer wrote the value.
const WRITE: u8 = 1;
/// A consumer read the value.
const READ: u8 = 2;
/// The block is being destroyed, and a reader still owns this slot.
const DESTROY: u8 = 4;

/// Number of live values a ticket index encodes before its block boundary.
#[inline]
const fn offset_of(idx: u64) -> usize {
  ((idx >> SHIFT) & LAP_OFF_MASK) as usize
}

/// Base index of the block holding `idx`.
#[inline]
const fn base_of(idx: u64) -> u64 {
  idx & !LAP_MASK_IDX
}

struct MpmcBlockSlot<T> {
  state: AtomicU8,
  val: UnsafeCell<MaybeUninit<T>>,
}

struct MpmcBlock<T> {
  next: AtomicPtr<Self>,
  /// Debug-only stamp of the block's `base_of` index, written before the block
  /// is published (initialization or successor install).
  ///
  /// Every claim asserts that the ticket it won lies inside the block it loaded
  /// from `tail`/`head`, which is the invariant that lets producers dereference
  /// `tail.block` instead of looking a block up by ticket. Release builds carry
  /// no field and no check.
  #[cfg(debug_assertions)]
  base: u64,
  slot_li: [MpmcBlockSlot<T>; BLOCK_CAP],
}

impl<T> MpmcBlock<T> {
  fn new_raw() -> NonNull<Self> {
    // SAFETY: every field has the all-zero bit pattern as its initial state:
    // null `next`, zero debug `base`, and an idle slot state whose
    // `MaybeUninit<T>` value is never read before a producer publishes it. A
    // fresh allocation therefore skips the whole per-slot write loop.
    let block = unsafe { Box::<Self>::new_zeroed().assume_init() };
    // SAFETY: `block` is a fresh heap allocation with a stable address.
    unsafe { NonNull::new_unchecked(Box::into_raw(block)) }
  }

  /// Stamps the block's base before it is published, debug builds only.
  ///
  /// # Safety
  ///
  /// The caller owns `ptr` exclusively and has not published it yet.
  #[inline]
  unsafe fn stamp_base(ptr: NonNull<Self>, base: u64) {
    #[cfg(debug_assertions)]
    // SAFETY: unique ownership per the caller contract.
    unsafe {
      (*ptr.as_ptr()).base = base;
    }
    #[cfg(not(debug_assertions))]
    {
      let _ = (ptr, base);
    }
  }

  /// Asserts that a claimed ticket lies inside the block loaded for it.
  ///
  /// A failed check means a claim ran ahead of the installed blocks, so the
  /// producer would write into a block the consumer already reclaimed. Nothing
  /// else in this file looks a block up by ticket, so this is the whole reason
  /// `tail.block`/`head.block` may be dereferenced directly.
  #[inline]
  fn debug_check_claim(block: *mut Self, idx: u64) {
    #[cfg(debug_assertions)]
    {
      debug_assert!(!block.is_null(), "ticket {idx} was claimed without a block");
      // SAFETY: the caller holds the claim on `idx`, so the block is live and
      // its `base` was published before the block was.
      let base = unsafe { (*block).base };
      debug_assert_eq!(
        base_of(idx),
        base,
        "ticket {idx} is outside the loaded block: a claim must not run ahead of the installed blocks"
      );
    }
    #[cfg(not(debug_assertions))]
    {
      let _ = (block, idx);
    }
  }

  /// Clears the link and every slot state before a spare block is reused.
  fn reset_for_reuse(ptr: NonNull<Self>) {
    // SAFETY: the caller owns `ptr` exclusively from the spare pool.
    unsafe {
      (*ptr.as_ptr())
        .next
        .store(ptr::null_mut(), Ordering::Relaxed);
      for slot in &(*ptr.as_ptr()).slot_li {
        slot.state.store(0, Ordering::Relaxed);
      }
    }
  }
}

impl<T> SpareBlock for MpmcBlock<T> {
  fn alloc_block() -> NonNull<Self> {
    Self::new_raw()
  }

  // SAFETY: forwards the caller's exclusive-ownership contract.
  unsafe fn prepare_reuse(ptr: NonNull<Self>) {
    Self::reset_for_reuse(ptr);
  }
}

struct MpmcEnd<T> {
  block: AtomicPtr<MpmcBlock<T>>,
  index: AtomicU64,
}

/// Unbounded lock-free MPMC queue using 63-slot contiguous blocks and exact per-slot reclaim.
pub struct MpmcSeg<T, const SPARE: usize = SPARE_CAP> {
  tail: CachePad<MpmcEnd<T>>,
  head: CachePad<MpmcEnd<T>>,
  /// Blocks cached for reuse. The lane keeps this inline, so a smaller
  /// capacity directly shrinks a channel that holds many lanes.
  spare: SparePool<MpmcBlock<T>, SPARE>,
}

// SAFETY: per-slot `WRITE`/`READ`/`DESTROY` handoff and unique ticket ownership ensure sound moves.
unsafe impl<T: Send, const SPARE: usize> Send for MpmcSeg<T, SPARE> {}
// SAFETY: producers coordinate on `tail.index`, consumers on `head.index`, and slots on their state.
unsafe impl<T: Send, const SPARE: usize> Sync for MpmcSeg<T, SPARE> {}

impl<T, const SPARE: usize> MpmcSeg<T, SPARE> {
  /// Constructs an unallocated [`MpmcSeg`] with the chosen spare capacity.
  ///
  /// Prefer [`MpmcSeg::new`] unless the caller owns a type that fixes `SPARE`
  /// (the shard lanes do); `new` keeps its type inference for the default pool.
  pub(crate) fn new_with_spare() -> Self {
    Self {
      tail: CachePad::new(MpmcEnd {
        block: AtomicPtr::new(ptr::null_mut()),
        index: AtomicU64::new(0),
      }),
      head: CachePad::new(MpmcEnd {
        block: AtomicPtr::new(ptr::null_mut()),
        index: AtomicU64::new(0),
      }),
      spare: SparePool::new(),
    }
  }

  /// Releases all cached spare blocks and returns how many left the pool.
  pub fn trim_spare(&self) -> usize {
    self.spare.trim_boxed()
  }

  #[cold]
  #[inline(never)]
  fn take_or_alloc_block(&self) -> NonNull<MpmcBlock<T>> {
    self.spare.take_or_alloc()
  }

  /// Hands a fully read block back to the spare pool, or frees it when the pool is full.
  #[cold]
  #[inline(never)]
  fn recycle_block(&self, old: NonNull<MpmcBlock<T>>) {
    // A block the tail still names is never reclaimable: the last-slot reader
    // frees a block only after the successor link is published, and the producer
    // that publishes that link has already moved `tail.block` on. Debug builds
    // pin the boundary so any future reclaim change has to keep it.
    debug_assert_ne!(
      old.as_ptr(),
      self.tail.block.load(Ordering::Acquire),
      "reclaiming the block the tail still names"
    );
    self.spare.recycle_boxed(old);
  }

  /// Waits for the producer of the block end to link the successor block.
  ///
  /// The caller already won the block-end claim and must hand `head` to the
  /// successor, so this wait cannot give up without the link: every peer is
  /// parked on the boundary index until this handoff publishes it. The
  /// producer links the successor during its claim, before publishing the
  /// value, so the link always arrives.
  #[cold]
  #[inline(never)]
  fn wait_next(&self, block: *mut MpmcBlock<T>) -> *mut MpmcBlock<T> {
    let mut backoff: Option<Backoff> = None;
    loop {
      // SAFETY: `block` stays live until the caller finishes reading its last slot,
      // and the producer links the successor before that slot is published.
      let next = unsafe { (*block).next.load(Ordering::Acquire) };
      if !next.is_null() {
        return next;
      }
      snooze_lazy(&mut backoff);
    }
  }

  /// Waits until a producer publishes the value of `slot`.
  ///
  /// The caller already claimed this ticket through `head.index`, so the wait
  /// cannot return early: an abandoned claim would leave the slot unread
  /// forever and stall `destroy` at it. Unlike the bounded rings, which probe
  /// before claiming and can answer `None`, the claimed-but-unwritten window
  /// here is covered by the producer's post-commit wake probes.
  #[cold]
  #[inline(never)]
  unsafe fn wait_write(slot: &MpmcBlockSlot<T>) {
    let mut backoff: Option<Backoff> = None;
    while slot.state.load(Ordering::Acquire) & WRITE == 0 {
      snooze_lazy(&mut backoff);
    }
  }

  /// Destroys every slot from `start` on, handing the block back once no reader is left.
  ///
  /// A slot whose `READ` is still clear gets `DESTROY` and returns: the reader that
  /// claimed it will read the value, see `DESTROY` in its own `fetch_or(READ)`, and
  /// resume destruction from the following slot. Exactly one caller therefore owns
  /// the final release.
  ///
  /// # Safety
  ///
  /// `this` points to a live block whose caller has read one of its slots, and no
  /// producer can still write into it.
  #[cold]
  #[inline(never)]
  unsafe fn destroy(&self, this: *mut MpmcBlock<T>, start: usize) {
    for i in start..BLOCK_CAP - 1 {
      // SAFETY: `this` is a live block owned by the destruction protocol.
      let slot = unsafe { (*this).slot_li.get_unchecked(i) };
      if slot.state.load(Ordering::Acquire) & READ == 0
        && slot.state.fetch_or(DESTROY, Ordering::AcqRel) & READ == 0
      {
        return;
      }
    }
    // SAFETY: every slot was read, so no reader can touch `this` again.
    let block = unsafe { NonNull::new_unchecked(this) };
    self.recycle_block(block);
  }

  /// Reads the value of a claimed slot and starts block destruction when it is the last.
  ///
  /// # Safety
  ///
  /// `block` and `offset` come from a winning `head.index` claim, so this caller
  /// owns the only read of that slot.
  #[inline]
  unsafe fn read_slot(&self, block: *mut MpmcBlock<T>, offset: usize) -> T {
    // SAFETY: the ticket claim grants exclusive access to `slot`.
    unsafe {
      let slot = (*block).slot_li.get_unchecked(offset);
      if slot.state.load(Ordering::Acquire) & WRITE == 0 {
        Self::wait_write(slot);
      }
      let val = (*slot.val.get()).assume_init_read();
      if offset + 1 == BLOCK_CAP {
        // The last live slot starts destruction instead of marking itself `READ`.
        self.destroy(block, 0);
      } else if slot.state.fetch_or(READ, Ordering::AcqRel) & DESTROY != 0 {
        // A peer began destruction while this slot was still being read.
        self.destroy(block, offset + 1);
      }
      val
    }
  }

  #[inline]
  fn claim_write_slot(&self) -> (*mut MpmcBlock<T>, usize) {
    let mut t_idx = self.tail.index.load(Ordering::Acquire);
    let mut block_ptr = self.tail.block.load(Ordering::Acquire);
    // `None` keeps the topology probe and the allocation out of the per-message path.
    let mut backoff: Option<Backoff> = None;
    // Prepared ahead of the block switch so peers wait for the link, not a `Box`.
    let mut next_block: Option<NonNull<MpmcBlock<T>>> = None;
    loop {
      if t_idx == 0 {
        // Allocate before the claim, like `init_first_block` in `MpscSeg`: a
        // panic in the `Box` allocation after the CAS would leave `tail.index`
        // at the init sentinel `1` and spin every producer forever. Losers of
        // the init race free their unlinked block below.
        let first = MpmcBlock::new_raw();
        if self
          .tail
          .index
          .compare_exchange_weak(0, 1, Ordering::AcqRel, Ordering::Acquire)
          .is_ok()
        {
          // SAFETY: the claim above grants unique ownership of `first`.
          unsafe { MpmcBlock::stamp_base(first, INIT_BASE) };
          self.head.block.store(first.as_ptr(), Ordering::Release);
          self.tail.block.store(first.as_ptr(), Ordering::Release);
          // `Release`, like every later ticket claim: the init cursors are the
          // publish half of the first enqueue; the producer's `light_barrier`
          // and the consumer's `heavy_barrier` close the wake edge.
          self.head.index.store(INIT_BASE, Ordering::Release);
          self.tail.index.store(INIT_BASE + STEP, Ordering::Release);
          return (first.as_ptr(), 0);
        }
        // SAFETY: another producer won the initialization race; `first` is
        // unlinked and still uniquely owned here.
        drop(unsafe { Box::from_raw(first.as_ptr()) });
        t_idx = self.tail.index.load(Ordering::Acquire);
        block_ptr = self.tail.block.load(Ordering::Acquire);
        spin_lazy(&mut backoff);
        continue;
      }
      if t_idx == 1 {
        // Another producer won the initialization claim and is publishing the block.
        spin_lazy(&mut backoff);
        t_idx = self.tail.index.load(Ordering::Acquire);
        block_ptr = self.tail.block.load(Ordering::Acquire);
        continue;
      }
      let offset = offset_of(t_idx);
      if offset >= BLOCK_CAP || block_ptr.is_null() {
        // A block-end producer is installing the successor.
        snooze_lazy(&mut backoff);
        t_idx = self.tail.index.load(Ordering::Acquire);
        block_ptr = self.tail.block.load(Ordering::Acquire);
        continue;
      }
      if offset + 1 == BLOCK_CAP && next_block.is_none() {
        next_block = Some(self.take_or_alloc_block());
      }
      let next_idx = t_idx.wrapping_add(STEP);
      match self.tail.index.compare_exchange_weak(
        t_idx,
        next_idx,
        Ordering::AcqRel,
        Ordering::Acquire,
      ) {
        Ok(_) => {
          if offset + 1 == BLOCK_CAP {
            // SAFETY: prepared above for exactly this branch.
            let next_blk = unsafe { next_block.take().unwrap_unchecked() };
            let next_base = base_of(t_idx).wrapping_add(BLOCK_STRIDE);
            // SAFETY: `next_blk` was never published, so this caller owns it.
            unsafe { MpmcBlock::stamp_base(next_blk, next_base) };
            // Order matters for reclaim: move the cursors first and link the
            // successor last. The consumer's last-slot reader waits for
            // `next`, so linking before the cursors moved would let it read
            // the last slot and reclaim this block while `tail.block` still
            // named it, and the next producer would write into freed memory.
            self.tail.block.store(next_blk.as_ptr(), Ordering::Release);
            self.tail.index.store(next_base, Ordering::Release);
            // SAFETY: `block_ptr` cannot be freed before this last slot is read.
            unsafe {
              (*block_ptr)
                .next
                .store(next_blk.as_ptr(), Ordering::Release);
            }
          } else if let Some(spare) = next_block.take() {
            // A retry moved this caller off the block end, so the prepared block
            // was never linked and is still uniquely owned.
            self.recycle_block(spare);
          }
          MpmcBlock::debug_check_claim(block_ptr, t_idx);
          return (block_ptr, offset);
        }
        Err(cur) => {
          if base_of(cur) != base_of(t_idx) || block_ptr.is_null() {
            block_ptr = self.tail.block.load(Ordering::Acquire);
          }
          t_idx = cur;
          spin_lazy(&mut backoff);
        }
      }
    }
  }

  #[inline]
  fn claim_read_slot(&self) -> Option<(*mut MpmcBlock<T>, usize)> {
    // `Acquire`: an "empty" answer pairs with a producer's `AcqRel` ticket
    // claim, and the caller already ran `heavy_barrier` on this wake edge.
    let mut h_idx = self.head.index.load(Ordering::Acquire);
    let mut block_ptr = self.head.block.load(Ordering::Acquire);
    let mut backoff: Option<Backoff> = None;
    loop {
      if h_idx < INIT_BASE {
        return None;
      }
      let offset = offset_of(h_idx);
      if offset >= BLOCK_CAP {
        // The reader that claimed the block end is moving `head` to the successor.
        snooze_lazy(&mut backoff);
        h_idx = self.head.index.load(Ordering::Acquire);
        block_ptr = self.head.block.load(Ordering::Acquire);
        continue;
      }
      if block_ptr.is_null() {
        snooze_lazy(&mut backoff);
        h_idx = self.head.index.load(Ordering::Acquire);
        block_ptr = self.head.block.load(Ordering::Acquire);
        continue;
      }
      let mut next_idx = h_idx.wrapping_add(STEP);
      if next_idx & HAS_NEXT == 0 {
        // The head does not know about a later block yet, so this lap is the
        // last one seen: probe the producer cursor exactly once.
        let t_idx = self.tail.index.load(Ordering::Acquire);
        if t_idx < INIT_BASE {
          return None;
        }
        // If no ticket was handed out past `head`, the queue is empty.
        if (h_idx >> SHIFT) == (t_idx >> SHIFT) {
          return None;
        }
        // The tail is in a later block: remember it so the rest of this block
        // never has to read the producer line again.
        if base_of(h_idx) != base_of(t_idx) {
          next_idx |= HAS_NEXT;
        }
      }
      match self.head.index.compare_exchange_weak(
        h_idx,
        next_idx,
        Ordering::AcqRel,
        Ordering::Acquire,
      ) {
        Ok(_) => {
          if offset + 1 == BLOCK_CAP {
            let next_ptr = self.wait_next(block_ptr);
            let mut next_index = (next_idx & !HAS_NEXT).wrapping_add(STEP);
            // SAFETY: `next_ptr` is the successor of a live block, so its link
            // is either already published or still null.
            if !unsafe { (*next_ptr).next.load(Ordering::Relaxed) }.is_null() {
              next_index |= HAS_NEXT;
            }
            self.head.block.store(next_ptr, Ordering::Release);
            self.head.index.store(next_index, Ordering::Release);
          }
          MpmcBlock::debug_check_claim(block_ptr, h_idx);
          return Some((block_ptr, offset));
        }
        Err(cur) => {
          if base_of(cur) != base_of(h_idx) || block_ptr.is_null() {
            block_ptr = self.head.block.load(Ordering::Acquire);
          }
          h_idx = cur;
          spin_lazy(&mut backoff);
        }
      }
    }
  }

  /// Appends `item` unconditionally to the unbounded queue.
  #[inline]
  pub fn push(&self, item: T) {
    let slot = ManuallyDrop::new(item);
    // SAFETY: `try_push_ptr` consumes `*slot` cleanly on `MpmcSeg`.
    let _ = unsafe { self.try_push_ptr(&raw const *slot) };
  }
}

impl<T> MpmcSeg<T> {
  /// Constructs an unallocated [`MpmcSeg`] consuming zero block memory until first write.
  pub fn new() -> Self {
    Self::new_with_spare()
  }
}

impl<T, const SPARE: usize> Default for MpmcSeg<T, SPARE> {
  #[inline]
  fn default() -> Self {
    Self::new_with_spare()
  }
}

impl<T, const SPARE: usize> RawQueue for MpmcSeg<T, SPARE> {
  type Item = T;
  const IS_BOUNDED: bool = false;
  const PUSH_CLOSES_SC: bool = true;

  #[inline]
  unsafe fn try_push_ptr(&self, src: *const T) -> bool {
    let (block_ptr, offset) = self.claim_write_slot();
    // SAFETY: exclusive ownership of slot `offset` until publishing `WRITE`; the
    // `fetch_or` keeps a `DESTROY` a reader may have set on this slot.
    unsafe {
      // On AArch64 (`LDSETL` + `LDAR`), `Release` RMW pairs with `LDAR` on
      // `on_send` even under `+rcpc`; x86 (`LOCK OR`) and Miri keep `SeqCst`.
      #[cfg(all(any(target_arch = "aarch64", target_arch = "arm64ec"), not(miri)))]
      const WRITE_ORDER: Ordering = Ordering::Release;
      #[cfg(not(all(any(target_arch = "aarch64", target_arch = "arm64ec"), not(miri))))]
      const WRITE_ORDER: Ordering = Ordering::SeqCst;
      let slot = (*block_ptr).slot_li.get_unchecked(offset);
      ptr::copy_nonoverlapping(src, (*slot.val.get()).as_mut_ptr(), 1);
      slot.state.fetch_or(WRITE, WRITE_ORDER);
    }
    true
  }

  #[inline]
  unsafe fn try_pop(&self) -> Option<T> {
    let (block_ptr, offset) = self.claim_read_slot()?;
    // SAFETY: winning `head.index` grants the exclusive read of `offset`.
    Some(unsafe { self.read_slot(block_ptr, offset) })
  }

  #[inline]
  fn len(&self) -> usize {
    // `Acquire`: a selector's post-park emptiness fallback reads this counter
    // after `heavy_barrier`, and the producer's claim is an `AcqRel` RMW.
    let h = self.head.index.load(Ordering::Acquire);
    let t = self.tail.index.load(Ordering::Acquire);
    if h < INIT_BASE || t < INIT_BASE {
      return 0;
    }
    // Decode each index as "full blocks before the lap times the live slots per
    // block, plus the in-lap offset capped at the block boundary".
    let total = |idx: u64| {
      let ticket = idx >> SHIFT;
      let lap = ticket / LAP as u64;
      let off = (ticket & LAP_OFF_MASK).min(BLOCK_CAP_U64);
      lap.saturating_mul(BLOCK_CAP_U64).saturating_add(off)
    };
    total(t).saturating_sub(total(h)) as usize
  }

  #[inline]
  fn cap(&self) -> Option<usize> {
    None
  }
}

impl<T, const SPARE: usize> RawSelectQueue for MpmcSeg<T, SPARE> {
  type Token = (*mut (), usize);
  const CLAIM_ON_SELECT: bool = true;

  #[inline]
  unsafe fn try_select(&self) -> Option<Self::Token> {
    let (block_ptr, offset) = self.claim_read_slot()?;
    Some((block_ptr.cast::<()>(), offset))
  }

  #[inline]
  unsafe fn read_token(&self, token: Self::Token) -> T {
    let (raw_blk, offset) = token;
    let block_ptr = raw_blk.cast::<MpmcBlock<T>>();
    // SAFETY: the caller owns `token` from `try_select` and consumes it once.
    unsafe { self.read_slot(block_ptr, offset) }
  }
}

impl<T, const SPARE: usize> Drop for MpmcSeg<T, SPARE> {
  fn drop(&mut self) {
    let mut h_idx = *self.head.index.get_mut() & !HAS_NEXT;
    let t_idx = *self.tail.index.get_mut() & !HAS_NEXT;
    let mut block = *self.head.block.get_mut();

    if h_idx >= INIT_BASE && !block.is_null() {
      while (h_idx >> SHIFT) < (t_idx >> SHIFT) {
        let offset = offset_of(h_idx);
        // SAFETY: `head` never stops on a block boundary, so `offset` is a
        // live slot, and every ticket below `tail` was written before
        // `&mut self` existed.
        let slot = unsafe { &mut (*block).slot_li[offset] };
        if *slot.state.get_mut() & WRITE != 0 {
          // SAFETY: live unconsumed item.
          unsafe { (*slot.val.get_mut()).assume_init_drop() };
        }
        if offset + 1 == BLOCK_CAP {
          // SAFETY: block chain owned exclusively during `Drop`.
          let next = unsafe { *(*block).next.get_mut() };
          // SAFETY: `block` was allocated via `Box::into_raw`.
          drop(unsafe { Box::from_raw(block) });
          block = next;
          h_idx = base_of(h_idx).wrapping_add(BLOCK_STRIDE);
        } else {
          h_idx = h_idx.wrapping_add(STEP);
        }
      }
      // Free the block that held the tail ticket and every successor it links,
      // including blocks prepared ahead of the last published ticket.
      while !block.is_null() {
        // SAFETY: exclusive `&mut self` walk over the remaining chain.
        let next = unsafe { *(*block).next.get_mut() };
        // SAFETY: `block` was allocated via `Box::into_raw`.
        drop(unsafe { Box::from_raw(block) });
        block = next;
      }
    }

    self.spare.trim_boxed();
  }
}

impl<T, const SPARE: usize> MultiProducer for MpmcSeg<T, SPARE> {}
impl<T, const SPARE: usize> MultiConsumer for MpmcSeg<T, SPARE> {}
