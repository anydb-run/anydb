//! Lazy-allocated lock-free unbounded MPSC segmented queue with contiguous slots.
//!
//! Producers claim a ticket with one `fetch_add`; the ticket's block is found
//! through the published `(base, block)` pair, walking back the immutable `prev`
//! chain when the installation ran ahead. Blocks are 128 contiguous slots for the
//! hardware prefetcher, and the single consumer releases a drained block into a
//! small spare pool instead of returning it to the allocator.

use alloc::boxed::Box;
use core::{
  cell::{Cell, UnsafeCell},
  fmt,
  hint::unreachable_unchecked,
  mem::{ManuallyDrop, MaybeUninit},
  ptr::{self, NonNull},
  sync::atomic::{AtomicPtr, AtomicU8, AtomicU64, Ordering},
};

use crate::{
  backoff::{Backoff, snooze_lazy, spin_lazy},
  pad::CachePad,
  raw::{MultiProducer, RawQueue, RawSelectQueue},
  seg_spare::{SpareBlock, SparePool},
};

/// Values one block holds; a power of two, so a ticket masks to its slot directly.
const BLOCK_CAP: usize = 128;
const BLOCK_CAP_U64: u64 = BLOCK_CAP as u64;
const BLOCK_MASK_U64: u64 = BLOCK_CAP_U64 - 1;
/// No block has been installed yet.
const NO_BASE: u64 = u64::MAX;
const SPARE_CAP: usize = 8;
/// Install the successor block once a ticket lands this close to the block end,
/// so peers that cross the boundary never wait for an allocation.
const INSTALL_FROM: usize = BLOCK_CAP - 1 - 16;

const SLOT_EMPTY: u8 = 0;
const SLOT_READY: u8 = 1;

const _: () = assert!(BLOCK_CAP.is_power_of_two());
const _: () = assert!(SLOT_EMPTY == 0);

struct MpscBlockSlot<T> {
  ready: AtomicU8,
  val: UnsafeCell<MaybeUninit<T>>,
}

struct MpscBlock<T> {
  next: AtomicPtr<Self>,
  /// Block whose successor this is; immutable once the block is published.
  prev: AtomicPtr<Self>,
  /// Base ticket of this block; immutable once the block is published.
  base: u64,
  slot_li: [MpscBlockSlot<T>; BLOCK_CAP],
}

impl<T> MpscBlock<T> {
  fn new_raw() -> NonNull<Self> {
    // SAFETY: every field has the all-zero bit pattern as its initial state:
    // null `next`/`prev`, zero `base`, and an empty `ready` slot whose
    // `MaybeUninit<T>` value is never read before a producer publishes it. A
    // fresh allocation therefore skips the whole per-slot write loop.
    let block = unsafe { Box::<Self>::new_zeroed().assume_init() };
    // SAFETY: `block` is a fresh heap allocation with a stable address.
    unsafe { NonNull::new_unchecked(Box::into_raw(block)) }
  }

  /// Clears the links and every slot state before a spare block is reused.
  fn reset_for_reuse(ptr: NonNull<Self>) {
    // SAFETY: the caller owns `ptr` exclusively from the spare pool.
    unsafe {
      (*ptr.as_ptr())
        .next
        .store(ptr::null_mut(), Ordering::Relaxed);
      (*ptr.as_ptr())
        .prev
        .store(ptr::null_mut(), Ordering::Relaxed);
      for slot in &(*ptr.as_ptr()).slot_li {
        slot.ready.store(SLOT_EMPTY, Ordering::Relaxed);
      }
    }
  }
}

impl<T> SpareBlock for MpscBlock<T> {
  fn alloc_block() -> NonNull<Self> {
    Self::new_raw()
  }

  // SAFETY: forwards the caller's exclusive-ownership contract.
  unsafe fn prepare_reuse(ptr: NonNull<Self>) {
    Self::reset_for_reuse(ptr);
  }
}

/// Published `(block, base)` pair of the newest installed block.
struct MpscTailBlk<T> {
  block: AtomicPtr<MpscBlock<T>>,
  /// Base ticket of the newest installed block, `NO_BASE` before the first push.
  base: AtomicU64,
}

struct MpscHead<T> {
  block: Cell<Option<NonNull<MpscBlock<T>>>>,
  /// Next pop ticket, published for `len` only: producers never read it.
  index: AtomicU64,
  /// Offset of the next pop inside `block`, `BLOCK_CAP` once the block is drained.
  local_idx: Cell<usize>,
  init_block: AtomicPtr<MpscBlock<T>>,
}

/// Unbounded lock-free MPSC queue with 128-slot contiguous blocks and spare reuse.
///
/// Allocates zero heap memory until the very first push. A producer claims its
/// ticket with one `fetch_add`, then finds the matching block through the public
/// `(base, block)` pair, walking the immutable `prev` chain when installation ran
/// ahead. The single consumer releases a drained block into a small spare pool.
///
/// The elected boundary ticket installs the successor block after its claim, so
/// a slow allocation delays the consumer at that boundary until the successor is
/// linked. Allocation failure aborts through the standard allocator; a custom
/// allocator that panics leaves the claimed ticket unpublished, which stalls the
/// single consumer at that offset.
pub struct MpscSeg<T, const SPARE: usize = SPARE_CAP> {
  /// Next push ticket, claimed by `fetch_add`. Kept on its own line so the
  /// claimants never bounce the `(block, base)` pair that `block_for` reads.
  tail_idx: CachePad<AtomicU64>,
  tail_blk: CachePad<MpscTailBlk<T>>,
  head: CachePad<MpscHead<T>>,
  /// Blocks cached for reuse. The lane keeps this inline, so a smaller
  /// capacity directly shrinks a channel that holds many lanes.
  spare: SparePool<MpscBlock<T>, SPARE>,
}

/// Consumer head: the block being drained and the next slot index inside it.
type ConsHead<T> = (NonNull<MpscBlock<T>>, usize);

// SAFETY: the `SLOT_READY` handoff moves each value from its producer to the
// single consumer; `T: Send` transfers it cleanly.
unsafe impl<T: Send, const SPARE: usize> Send for MpscSeg<T, SPARE> {}
// SAFETY: `Sync` is sound because every producer claims a distinct ticket with
// the atomic `fetch_add` on `tail_idx`, so exactly one producer owns each slot
// offset, and the single consumer only reads `SLOT_READY` slots and is the sole
// mutator of `head`. A drained block enters the spare pool only after every
// slot was popped, and a reclaimed block is reset before it is linked again.
// `T: Send` moves each value exactly once.
unsafe impl<T: Send, const SPARE: usize> Sync for MpscSeg<T, SPARE> {}

impl<T, const SPARE: usize> MpscSeg<T, SPARE> {
  /// Constructs an unallocated [`MpscSeg`] with the chosen spare capacity.
  ///
  /// Prefer [`MpscSeg::new`] unless the caller owns a type that fixes `SPARE`
  /// (the shard lanes do); `new` keeps its type inference for the default pool.
  pub(crate) fn new_with_spare() -> Self {
    Self {
      tail_idx: CachePad::new(AtomicU64::new(0)),
      tail_blk: CachePad::new(MpscTailBlk {
        block: AtomicPtr::new(ptr::null_mut()),
        base: AtomicU64::new(NO_BASE),
      }),
      head: CachePad::new(MpscHead {
        block: Cell::new(None),
        index: AtomicU64::new(0),
        local_idx: Cell::new(0),
        init_block: AtomicPtr::new(ptr::null_mut()),
      }),
      spare: SparePool::new(),
    }
  }

  /// Frees any cached spare blocks and returns the number of released blocks.
  pub fn trim_spare(&self) -> usize {
    self.spare.trim_boxed()
  }

  #[cold]
  #[inline(never)]
  fn take_or_alloc_block(&self) -> NonNull<MpscBlock<T>> {
    self.spare.take_or_alloc()
  }

  /// Hands a fully drained block back to the spare pool, or frees it when the pool is full.
  #[cold]
  #[inline(never)]
  fn recycle_block(&self, old: NonNull<MpscBlock<T>>) {
    self.spare.recycle_boxed(old);
  }

  /// Installs the empty first block on the first push.
  #[cold]
  #[inline(never)]
  fn init_first_block(&self) {
    let fresh = MpscBlock::new_raw();
    // SAFETY: `fresh` is uniquely owned until the CAS publishes it.
    unsafe {
      (*fresh.as_ptr())
        .prev
        .store(ptr::null_mut(), Ordering::Relaxed);
      (*fresh.as_ptr()).base = 0;
    }
    if self
      .tail_blk
      .block
      .compare_exchange(
        ptr::null_mut(),
        fresh.as_ptr(),
        Ordering::AcqRel,
        Ordering::Acquire,
      )
      .is_ok()
    {
      // `Release` publishes the first block; the consumer's cold recheck runs
      // after `heavy_barrier`, and the producer's `light_barrier` closes the edge.
      self
        .head
        .init_block
        .store(fresh.as_ptr(), Ordering::Release);
      // Publish the base after the block, so a reader that sees the base also
      // sees the pointer.
      self.tail_blk.base.store(0, Ordering::Release);
    } else {
      // SAFETY: another producer won the initialization race; `fresh` is unlinked.
      drop(unsafe { Box::from_raw(fresh.as_ptr()) });
    }
  }

  /// Waits until the block for `target` is installed, then returns it.
  ///
  /// Reads the base before the pointer: the installer publishes the pointer first,
  /// so a base at or past `target` proves every block from `target` on is linked
  /// and alive (the caller's unwritten ticket keeps them from being reclaimed).
  #[inline]
  fn block_for(&self, target: u64) -> NonNull<MpscBlock<T>> {
    let base = self.tail_blk.base.load(Ordering::Acquire);
    if base != NO_BASE && base >= target {
      let ptr = self.tail_blk.block.load(Ordering::Acquire);
      if let Some(cur) = NonNull::new(ptr) {
        // SAFETY: `cur` is `target`'s block or a later one, all still live.
        if unsafe { (*cur.as_ptr()).base } == target {
          return cur;
        }
        return self.walk_back(cur, target);
      }
    }
    self.block_slow(target)
  }

  /// Waits until the block for `target` is installed, then returns it.
  ///
  /// Only the elected `INSTALL_FROM` producer of the predecessor block links the
  /// successor, so this path never touches a block that the consumer may already
  /// have recycled. A helper install is deliberately avoided: `target`'s own
  /// predecessor lies entirely below every ticket this thread holds, so the
  /// consumer can drain and recycle it into the pointer spare pool, which has no
  /// hazard or epoch protection — a `next` CAS on such a block would be UB and
  /// its `base` read a data race. Waiting for the elected producer is therefore
  /// the only sound choice: it is at worst a stall (that thread links the block
  /// as soon as it runs), never a deadlock, and the fast path stays unchanged.
  #[cold]
  #[inline(never)]
  fn block_slow(&self, target: u64) -> NonNull<MpscBlock<T>> {
    let mut backoff: Option<Backoff> = None;
    loop {
      // The first block has no predecessor to be elected, so the slow path
      // installs it itself; it is the only install performed here.
      if self.tail_blk.block.load(Ordering::Acquire).is_null() {
        self.init_first_block();
        spin_lazy(&mut backoff);
        continue;
      }
      // The base is published after the pointer, so `base >= target` proves the
      // newest linked block is at or above `target` and still alive.
      let base = self.tail_blk.base.load(Ordering::Acquire);
      if base == NO_BASE || base < target {
        // Installation has not reached this ticket's block yet.
        snooze_lazy(&mut backoff);
        continue;
      }
      let Some(cur) = NonNull::new(self.tail_blk.block.load(Ordering::Acquire)) else {
        spin_lazy(&mut backoff);
        continue;
      };
      // SAFETY: `base >= target` proves every block from `target` on is linked
      // and kept alive by this thread's unwritten ticket.
      return if unsafe { (*cur.as_ptr()).base } == target {
        cur
      } else {
        self.walk_back(cur, target)
      };
    }
  }

  /// Walks back the immutable `prev` chain to the block starting at `target`.
  ///
  /// Only blocks above `target` are traversed, and those are all ahead of the
  /// caller's unwritten ticket, so the single consumer can never have freed them.
  #[cold]
  #[inline(never)]
  fn walk_back(&self, mut cur: NonNull<MpscBlock<T>>, target: u64) -> NonNull<MpscBlock<T>> {
    loop {
      // SAFETY: `cur.base > target`, so `cur` and its predecessor are live.
      let prev = unsafe { (*cur.as_ptr()).prev.load(Ordering::Acquire) };
      // A block above `target` is never the first block, so its `prev` is set.
      debug_assert!(!prev.is_null(), "block above target lost its predecessor");
      // SAFETY: the invariant above holds; the pointer came from `Box::into_raw`.
      cur = unsafe { NonNull::new_unchecked(prev) };
      // SAFETY: `cur` is on the live chain at or above `target`, so it is alive.
      if unsafe { (*cur.as_ptr()).base } == target {
        return cur;
      }
    }
  }

  /// Links the successor of the block starting at `base`.
  ///
  /// The elected `INSTALL_FROM` producer of `block` is the only caller, so the
  /// allocation happens at most once per boundary. The standard allocator
  /// aborts instead of unwinding when it fails, so a claimed ticket is never
  /// stranded by an allocation failure between its claim and its slot publish;
  /// a custom allocator that panics is outside this queue's contract.
  ///
  /// The `block.next` store publishes the block. The elected installer is
  /// unique per boundary, so the link is still null when this runs.
  #[cold]
  #[inline(never)]
  fn install_next(&self, block: NonNull<MpscBlock<T>>, base: u64) {
    let next = self.take_or_alloc_block();
    let next_base = base.wrapping_add(BLOCK_CAP_U64);
    // SAFETY: `next` is uniquely owned until the store below publishes it.
    unsafe {
      (*next.as_ptr()).base = next_base;
      (*next.as_ptr())
        .prev
        .store(block.as_ptr(), Ordering::Release);
    }
    // SAFETY: `block` is a live block owned by the queue and only the elected
    // installer writes its `next`, which is still null here.
    // `Release`: publishes the successor's `base`/`prev` and the link for the
    // consumer's chunk-boundary `Acquire` probe.
    unsafe {
      (*block.as_ptr())
        .next
        .store(next.as_ptr(), Ordering::Release);
    }
    // Pointer first, then base: `block_for` relies on that order.
    self.tail_blk.block.store(next.as_ptr(), Ordering::Release);
    self.tail_blk.base.store(next_base, Ordering::Release);
  }

  /// Appends `item` unconditionally to the tail of the unbounded queue.
  #[inline]
  pub fn push(&self, item: T) {
    let slot = ManuallyDrop::new(item);
    // SAFETY: `try_push_ptr` always moves `*slot` into the claimed slot cleanly.
    let _ = unsafe { self.try_push_ptr(&raw const *slot) };
  }

  /// Number of tickets claimed so far, i.e. messages ever pushed to this queue.
  ///
  /// Monotonic and only read by a consumer that tracks how many it popped, to
  /// skip a lane with nothing new without touching its block cursor. Only the
  /// `std`-gated sharded lane reads this.
  ///
  /// `Acquire` is load bearing: it pairs with the producer's
  /// `tail_idx.fetch_add(1, Ordering::AcqRel)` in [`Self::try_push_ptr`] and with
  /// the `slot.ready` release publish behind it. The sharded consumer reads this
  /// as the last probe before sleeping, after `park_edge` closed the wait-state
  /// publication edge: [`crate::MpscShardSeg::try_pop`], `try_pop_final` and
  /// `try_select` scan the non-hot lanes with this load, and a stale value makes
  /// them skip a lane that already holds the message they are about to park
  /// on. A `Relaxed` load may be reordered before the waiter's registration
  /// store (no `STLR -> LDR` order on ARMv8, no release/acquire edge in the
  /// C++20 model), while the producer's waiter probe may still miss that
  /// registration, which loses the wakeup. `Acquire` restores the `STLR -> LDAR`
  /// RCsc order the SC protocol assumes.
  #[inline]
  #[cfg(feature = "std")]
  pub(crate) fn push_cnt(&self) -> u64 {
    self.tail_idx.load(Ordering::Acquire)
  }

  #[inline]
  fn ensure_cons_head(&self) -> Option<ConsHead<T>> {
    if let Some(blk) = self.head.block.get() {
      return Some((blk, self.head.local_idx.get()));
    }
    // `Acquire`: a null probe is the empty result; the producer published the
    // first block with `Release`, and the caller already ran `heavy_barrier`.
    let init = NonNull::new(self.head.init_block.load(Ordering::Acquire))?;
    self.head.block.set(Some(init));
    self.head.local_idx.set(0);
    Some((init, 0))
  }
}

impl<T> MpscSeg<T> {
  /// Constructs an unallocated [`MpscSeg`] occupying zero heap blocks until first write.
  pub fn new() -> Self {
    Self::new_with_spare()
  }
}

impl<T, const SPARE: usize> fmt::Debug for MpscSeg<T, SPARE> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    // The intrusive blocks are raw-pointer linked, so only the shape reports.
    f.debug_struct("MpscSeg").finish_non_exhaustive()
  }
}

impl<T, const SPARE: usize> Default for MpscSeg<T, SPARE> {
  #[inline]
  fn default() -> Self {
    Self::new_with_spare()
  }
}

impl<T, const SPARE: usize> RawQueue for MpscSeg<T, SPARE> {
  type Item = T;
  const IS_BOUNDED: bool = false;

  #[inline]
  unsafe fn try_push_ptr(&self, src: *const T) -> bool {
    // One `fetch_add` claims the ticket; block installation is a separate,
    // cold path, and a ticket is never wasted. `AcqRel` pairs the ticket
    // advance with the consumer's `Acquire` emptiness probe.
    //
    // No pre-claim probe of `tail_idx` is issued to guess whether this ticket
    // installs the next block: that extra load targets the same contended line
    // the `fetch_add` below needs exclusive, so it costs a full coherence
    // stall in the hot path. Preparing a block before the claim only moved an
    // inevitable allocation earlier, and a stale guess wasted it outright.
    let ticket = self.tail_idx.fetch_add(1, Ordering::AcqRel);
    let target = ticket & !BLOCK_MASK_U64;
    let block = self.block_for(target);
    let offset = (ticket & BLOCK_MASK_U64) as usize;
    if offset == INSTALL_FROM {
      // Exactly one ticket per block elects the successor installer, so peers
      // crossing the boundary never race `install_next`, and the elected
      // block's `next` is still null.
      self.install_next(block, target);
    }
    // SAFETY: exclusive ownership of `offset` in `block` until `SLOT_READY`.
    unsafe {
      let slot = (*block.as_ptr()).slot_li.get_unchecked(offset);
      ptr::copy_nonoverlapping(src, (*slot.val.get()).as_mut_ptr(), 1);
      // `Release`: the item-visibility publish paired with the consumer's probe.
      slot.ready.store(SLOT_READY, Ordering::Release);
    }
    true
  }

  #[inline]
  unsafe fn try_pop(&self) -> Option<T> {
    let (mut block, mut off) = self.ensure_cons_head()?;
    if off == BLOCK_CAP {
      // The producer elected at `INSTALL_FROM` links the successor before it
      // publishes its own slot, and reaching `BLOCK_CAP` proves every slot of
      // this block was popped, so the link is already visible.
      // SAFETY: that published link is read here and the successor is live.
      let next = unsafe { (*block.as_ptr()).next.load(Ordering::Acquire) };
      debug_assert!(
        !next.is_null(),
        "chunk boundary reached without a linked successor"
      );
      // SAFETY: the invariant above holds; the pointer came from `Box::into_raw`.
      let next = unsafe { NonNull::new_unchecked(next) };
      self.recycle_block(block);
      block = next;
      off = 0;
      self.head.block.set(Some(block));
      self.head.local_idx.set(0);
    }
    // SAFETY: `block` is live on the consumer side until every slot is popped.
    let slot = unsafe { (*block.as_ptr()).slot_li.get_unchecked(off) };
    // `Acquire`: the emptiness probe paired with the producer's `Release` publish.
    if slot.ready.load(Ordering::Acquire) != SLOT_READY {
      return None;
    }
    // SAFETY: the producer published the payload before `SLOT_READY`.
    let val = unsafe { (*slot.val.get()).assume_init_read() };
    off += 1;
    self.head.local_idx.set(off);
    // SAFETY: `block` is live on the consumer side until every slot is popped.
    let ticket = unsafe { (*block.as_ptr()).base } + off as u64;
    // Relaxed: producers never read the head, so only `len` readers see it.
    self.head.index.store(ticket, Ordering::Relaxed);
    Some(val)
  }

  #[inline]
  fn len(&self) -> usize {
    // `Acquire`: a selector's post-park emptiness fallback reads this counter
    // after `heavy_barrier`, and the producer's claim is an `AcqRel` RMW.
    let head = self.head.index.load(Ordering::Acquire);
    let tail = self.tail_idx.load(Ordering::Acquire);
    // `head` is the next pop ticket and `tail` the next push ticket.
    tail.saturating_sub(head) as usize
  }

  #[inline]
  fn cap(&self) -> Option<usize> {
    None
  }
}

impl<T, const SPARE: usize> RawSelectQueue for MpscSeg<T, SPARE> {
  type Token = u8;

  #[inline]
  unsafe fn try_select(&self) -> Option<Self::Token> {
    let (block, off) = self.ensure_cons_head()?;
    let (block, off) = if off == BLOCK_CAP {
      // The drained block was linked before its last slot became ready, so the
      // successor exists at the chunk boundary.
      // SAFETY: that published link is read here and the successor is live.
      let next = unsafe { (*block.as_ptr()).next.load(Ordering::Acquire) };
      debug_assert!(
        !next.is_null(),
        "chunk boundary reached without a linked successor"
      );
      // SAFETY: the invariant above holds; the pointer came from `Box::into_raw`.
      (unsafe { NonNull::new_unchecked(next) }, 0)
    } else {
      (block, off)
    };
    // SAFETY: checking `ready` does not advance the consumer cursor.
    let slot = unsafe { (*block.as_ptr()).slot_li.get_unchecked(off) };
    // `Acquire`: the readiness probe paired with the producer's `Release` publish.
    (slot.ready.load(Ordering::Acquire) == SLOT_READY).then_some(1)
  }

  #[inline]
  unsafe fn read_token(&self, _token: Self::Token) -> T {
    // SAFETY: `read_token` is the single consumer of the claimed slot.
    let Some(item) = (unsafe { self.try_pop() }) else {
      debug_assert!(false, "MpscSeg token must read valid item");
      // SAFETY: `token` came from `try_select` on this single consumer.
      unsafe { unreachable_unchecked() }
    };
    item
  }
}

impl<T, const SPARE: usize> Drop for MpscSeg<T, SPARE> {
  fn drop(&mut self) {
    let tail_ticket = *self.tail_idx.get_mut();
    let (mut block, mut off, mut ticket) = match self.head.block.get() {
      Some(blk) => {
        let off = self.head.local_idx.get();
        // SAFETY: `blk` is the consumer's live block during `Drop`.
        let ticket = unsafe { (*blk.as_ptr()).base } + off as u64;
        (Some(blk), off, ticket)
      }
      None => (NonNull::new(*self.head.init_block.get_mut()), 0, 0),
    };

    while let Some(blk) = block {
      if off >= BLOCK_CAP {
        // The consumer drained this block but has not advanced its pointer yet.
        // SAFETY: exclusive `&mut self` walk over the block chain.
        let next = unsafe { *(*blk.as_ptr()).next.get_mut() };
        // SAFETY: `blk` was allocated via `Box::into_raw`.
        drop(unsafe { Box::from_raw(blk.as_ptr()) });
        block = NonNull::new(next);
        off = 0;
        // `ticket` already equals the successor's base.
        continue;
      }
      // SAFETY: exclusive `&mut self` access to the current block.
      let raw = unsafe { &mut *blk.as_ptr() };
      while off < BLOCK_CAP && ticket < tail_ticket {
        let slot = &mut raw.slot_li[off];
        if *slot.ready.get_mut() == SLOT_READY {
          // SAFETY: slot holds an initialized unpopped element.
          unsafe { (*slot.val.get_mut()).assume_init_drop() };
        }
        off += 1;
        ticket = ticket.wrapping_add(1);
      }
      let next = *raw.next.get_mut();
      // SAFETY: `blk` was allocated via `Box::into_raw`.
      drop(unsafe { Box::from_raw(blk.as_ptr()) });
      block = NonNull::new(next);
      off = 0;
      if ticket < tail_ticket {
        continue;
      }
      // The successor chain holds no value past `tail`.
      while let Some(rest) = block {
        // SAFETY: exclusive `&mut self` walk over the remaining chain.
        let raw = unsafe { &mut *rest.as_ptr() };
        let next = *raw.next.get_mut();
        // SAFETY: `rest` was allocated via `Box::into_raw`.
        drop(unsafe { Box::from_raw(rest.as_ptr()) });
        block = NonNull::new(next);
      }
    }

    self.spare.trim_boxed();
  }
}

impl<T, const SPARE: usize> MultiProducer for MpscSeg<T, SPARE> {}
