//! Sharded unbounded MPMC queue: one independent [`MpmcSeg`] per producer lane.
//!
//! The plain [`MpmcSeg`] has every producer claim a ticket on one shared
//! `tail.index` line and every consumer claim on one shared `head.index` line.
//! Beyond a handful of threads those two lines become the bottleneck. This queue
//! routes each producer thread to its own lane with a private [`MpmcSeg`], so the
//! claim lines and slot blocks of two producers never share a cache line unless
//! their thread-lane ids collide (a lane is itself a full MPMC queue, so a
//! collision stays correct).
//!
//! The lanes are independent queues; the consumer fan-out only picks a lane to
//! probe. Each lane keeps the whole `MpmcSeg` reclamation protocol (per-slot
//! `WRITE`/`READ`/`DESTROY`, block-end handoff, spare pool) unchanged, so the
//! block-reclamation invariants of issue 212 hold lane by lane. No shard-level
//! block or ticket state crosses a lane.
//!
//! ## Consumer scan
//!
//! `MpmcSeg` is already multi-consumer, so every consumer may pop from every
//! lane. A thread keeps its own scan cursor in thread-local storage and starts
//! after the lane it last drained, which spreads concurrent consumers over the
//! lanes without a shared cursor line. A scan visits every active lane once, so
//! a ready lane is served within one sweep and no lane starves.
//!
//! A `try_pop` that finds a lane empty may still return `None` after a producer
//! pushes into a lane the same scan already passed. That is the same spurious
//! empty a single `MpmcSeg` exposes, and the blocking and async wait loops
//! recheck the queue after arming.
//!
//! ## Ordering contract
//!
//! Each lane is FIFO per ticket, and a producer thread always lands on the same
//! lane, so every send a producer thread performs stays in order with the other
//! sends from that same thread. Different producers have no order guarantee.
//!
//! The lane comes from the *thread*, not from the sender handle. A handle moved
//! to another thread sends its later messages on a different lane, and a consumer
//! may observe them before the handle's earlier messages from the previous
//! thread. Callers that need one handle's messages in order across a thread move
//! must keep the handle on one thread or use [`MpmcSeg`] directly.

use core::{
  cell::Cell,
  fmt,
  hint::unreachable_unchecked,
  sync::atomic::{AtomicUsize, Ordering},
};

use crate::{
  raw::{MultiConsumer, MultiProducer, RawQueue, RawSelectQueue},
  seg_mpmc::{BLOCK_CAP, MpmcSeg},
  seg_shard::{Lane, SHARD_CNT, SHARD_MASK, Shard, debug_shard, scan_used_hot},
};

/// Spare blocks cached per lane. One spare covers a simple drain/refill cycle,
/// but the 16-producer block-boundary scene recycles a second block often
/// enough that a single slot falls back to the allocator; two keeps that churn
/// off the hot path while still dropping two empty cache lines per lane.
const LANE_SPARE: usize = 2;

/// Bits of a select token reserved for the lane index.
const LANE_SHIFT: usize = 8;
/// Mask of the in-lane `MpmcSeg` select token fields (block pointer is separate).
const OFFSET_MASK: usize = (1 << LANE_SHIFT) - 1;
/// A wider block would silently truncate the slot offset packed below the lane.
const _: () = assert!(BLOCK_CAP < 1 << LANE_SHIFT);

/// Process-wide monotonic counter handing each consumer thread a first hot lane.
static NEXT_SCAN: AtomicUsize = AtomicUsize::new(0);
/// Consecutive wins the hot lane may take when many lanes are active.
const SKEW_MAX: u8 = 32;
/// Higher hot-lane affinity when at most four producer lanes are active.
const LOW_LANE_SKEW_MAX: u8 = 255;

thread_local! {
  /// Packed `(hot_lane, skew)` for this consumer thread; `usize::MAX` until use.
  static SCAN: Cell<(usize, u8)> = const { Cell::new((usize::MAX, 0)) };
}

// SAFETY: the lane is built and destroyed by the shard table only.
impl<T> Lane for MpmcSeg<T, LANE_SPARE> {
  #[inline]
  fn new_lane() -> Self {
    Self::new_with_spare()
  }

  #[inline]
  fn trim_spare(&self) -> usize {
    MpmcSeg::trim_spare(self)
  }
}

/// Unbounded MPMC queue that gives each producer thread its own [`MpmcSeg`] lane.
///
/// Construction allocates only the fixed lane array (inside the channel's
/// `Arc`). Both the lane shell and its first block are allocated on that lane's
/// first push, so an unused channel holds neither. A first push therefore pays
/// two allocations (the shell, then the block); steady state pays none.
pub struct MpmcShardSeg<T> {
  /// Lazily installed lane table shared with the other shard flavor.
  shard: Shard<MpmcSeg<T, LANE_SPARE>>,
}

// SAFETY: every lane is an independent `MpmcSeg` whose `Send`/`Sync` contract
// holds for `T: Send`; the shard array only adds routing.
unsafe impl<T: Send> Send for MpmcShardSeg<T> {}
// SAFETY: producers only set bits in `used` (monotonic `fetch_or`) and push into
// their own lane; consumers only probe lanes. No shard-level state is mutated.
unsafe impl<T: Send> Sync for MpmcShardSeg<T> {}

impl<T> MpmcShardSeg<T> {
  /// Constructs an empty sharded queue with no message blocks allocated yet.
  pub fn new() -> Self {
    Self {
      shard: Shard::new(),
    }
  }

  /// Frees every installed lane's cached spare blocks and returns the count.
  pub fn trim_spare(&self) -> usize {
    self.shard.trim_spare()
  }

  /// Returns the lowest used lane above `i`, wrapping to the lowest used lane.
  #[inline]
  fn next_used(used: usize, i: usize) -> usize {
    let next = (i + 1) & SHARD_MASK;
    if used & (1usize << next) != 0 {
      return next;
    }
    let bits = used.rotate_right((i + 1) as u32);
    (i + 1 + bits.trailing_zeros() as usize) & SHARD_MASK
  }

  /// Records a hit on the current hot lane and rotates past the lane skew cap.
  #[inline]
  fn hot_hit(cell: &Cell<(usize, u8)>, i: usize, skew: u8, used: usize) {
    let limit = if used.count_ones() <= 4 {
      LOW_LANE_SKEW_MAX
    } else {
      SKEW_MAX
    };
    let next_skew = skew + 1;
    if next_skew >= limit {
      // Probe the next used lane first on the following call; a hot lane still
      // wins every other sweep, so no lane starves.
      cell.set((Self::next_used(used, i), 0));
    } else {
      cell.set((i, next_skew));
    }
  }

  /// Current hot lane and its consecutive-win count for this consumer thread.
  #[inline]
  fn hot_lane(cell: &Cell<(usize, u8)>) -> (usize, u8) {
    let (mut hot, skew) = cell.get();
    if hot == usize::MAX {
      hot = NEXT_SCAN.fetch_add(1, Ordering::Relaxed) & SHARD_MASK;
      cell.set((hot, 0));
    } else {
      hot &= SHARD_MASK;
    }
    (hot, skew)
  }

  /// Pops one message, probing the hot lane before the rest of the sweep.
  #[inline]
  fn pop_scan(&self, used: usize) -> Option<T> {
    SCAN.with(|cell| {
      let (hot, skew) = Self::hot_lane(cell);
      scan_used_hot(
        used,
        hot,
        |i| match self.shard.lane_loaded(i).and_then(|lane| {
          // SAFETY: the shard owns one consumer per lane.
          unsafe { lane.try_pop() }
        }) {
          Some(v) => {
            Self::hot_hit(cell, i, skew, used);
            Some(v)
          }
          None => {
            cell.set((i, 0));
            None
          }
        },
        |i| {
          // SAFETY: the shard owns one consumer per lane.
          let v = unsafe { self.shard.lane_loaded(i)?.try_pop() }?;
          cell.set((i, 1));
          Some(v)
        },
      )
    })
  }

  /// Claims one select token, probing the hot lane before the rest of the sweep.
  #[inline]
  fn select_scan(&self, used: usize) -> Option<(*mut (), usize)> {
    SCAN.with(|cell| {
      let (hot, skew) = Self::hot_lane(cell);
      scan_used_hot(
        used,
        hot,
        |i| match self.shard.lane_loaded(i).and_then(|lane| {
          // SAFETY: the shard owns one consumer per lane.
          unsafe { lane.try_select() }
        }) {
          Some((raw, off)) => {
            Self::hot_hit(cell, i, skew, used);
            Some((raw, off | (i << LANE_SHIFT)))
          }
          None => {
            cell.set((i, 0));
            None
          }
        },
        |i| {
          // SAFETY: the shard owns one consumer per lane.
          let (raw, off) = unsafe { self.shard.lane_loaded(i)?.try_select() }?;
          cell.set((i, 1));
          Some((raw, off | (i << LANE_SHIFT)))
        },
      )
    })
  }
}

impl<T> fmt::Debug for MpmcShardSeg<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    debug_shard(f, "MpmcShardSeg", self.shard.used())
  }
}

impl<T> Default for MpmcShardSeg<T> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl<T> RawQueue for MpmcShardSeg<T> {
  type Item = T;
  const IS_BOUNDED: bool = false;
  const PUSH_CLOSES_SC: bool = true;

  #[inline]
  unsafe fn try_push_ptr(&self, src: *const T) -> bool {
    // SAFETY: the caller's `try_push_ptr` contract forwards to the installed lane.
    unsafe { self.shard.try_push_ptr(src) }
  }

  #[inline]
  unsafe fn try_pop(&self) -> Option<T> {
    // `Acquire`: pairs with the producer's `Release` bit set, so a lane this
    // reader now scans has had its bitmap write happen before the scan.
    let used = self.shard.used();
    self.pop_scan(used)
  }

  #[inline]
  fn len(&self) -> usize {
    self.shard.len()
  }

  #[inline]
  fn cap(&self) -> Option<usize> {
    None
  }
}

impl<T> RawSelectQueue for MpmcShardSeg<T> {
  type Token = (*mut (), usize);
  const CLAIM_ON_SELECT: bool = true;

  #[inline]
  unsafe fn try_select(&self) -> Option<Self::Token> {
    let used = self.shard.used();
    self.select_scan(used)
  }

  #[inline]
  unsafe fn read_token(&self, token: Self::Token) -> T {
    let (raw, packed) = token;
    let idx = packed >> LANE_SHIFT;
    let off = packed & OFFSET_MASK;
    debug_assert!(idx < SHARD_CNT, "lane index out of range");
    let Some(lane) = self.shard.lane_loaded(idx) else {
      debug_assert!(false, "selected lane must be installed");
      // SAFETY: `token` came from `try_select` on this queue, so `idx` is installed.
      unsafe { unreachable_unchecked() }
    };
    // SAFETY: the token came from `try_select` on this queue, so `(raw, off)`
    // is that installed lane's own token.
    unsafe { lane.read_token((raw, off)) }
  }
}

impl<T> MultiProducer for MpmcShardSeg<T> {}
impl<T> MultiConsumer for MpmcShardSeg<T> {}
