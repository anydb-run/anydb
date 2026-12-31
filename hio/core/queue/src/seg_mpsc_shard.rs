//! Sharded unbounded MPSC queue: one independent [`MpscSeg`] per producer lane.
//!
//! The plain [`MpscSeg`] claims every message on a single `tail_idx` line shared
//! by all producers, and packs every producer's messages into the same block
//! cache lines. With many producers that line and those slot lines ping-pong
//! across cores, so the per-message claim becomes a coherence bottleneck.
//!
//! This queue shards the message space instead: a producer is pinned to a lane
//! by its thread identity, and each lane owns a private [`MpscSeg`] with its own
//! claim line and slot blocks. Two producers therefore never contend on a claim
//! line or a slot line (unless their lanes collide, which stays correct because
//! a lane is itself multi-producer). The single consumer round-robins over the
//! active lanes, draining whichever lane currently has a ready message.
//!
//! ## Ordering contract
//!
//! Each lane is FIFO, and a thread always lands on the same lane, so every send
//! a producer thread performs stays in order with the other sends from that same
//! thread. Different producers have no order guarantee: the consumer drains one
//! lane at a time, so two producers' messages may be interleaved or reversed.
//!
//! The lane is chosen from the *thread*, not from the sender handle. A single
//! sender handle that is moved to another thread sends its later messages on a
//! different lane, and the consumer may observe them before the handle's earlier
//! messages from the previous thread. This is weaker than the single-chain
//! [`MpscSeg`], which orders every message of one handle by ticket. Callers that
//! need per-handle FIFO across a thread move must keep the handle on one thread
//! or synchronize their sends themselves.

use core::{array::from_fn, cell::Cell, fmt, hint::unreachable_unchecked};

use crate::{
  pad::CachePad,
  raw::{MultiProducer, RawQueue, RawSelectQueue},
  seg_mpsc::MpscSeg,
  seg_shard::{Lane, SHARD_CNT, SHARD_MASK, Shard, debug_shard, scan_used_hot},
};

/// Spare blocks cached per lane. A shard multiplies this array by
/// [`SHARD_CNT`], and one spare per lane already covers the drain/refill cycle,
/// so the default eight-block pool would cost 15 empty cache lines per lane.
const LANE_SPARE: usize = 1;

// SAFETY: the lane is built and destroyed by the shard table only.
impl<T> Lane for MpscSeg<T, LANE_SPARE> {
  #[inline]
  fn new_lane() -> Self {
    Self::new_with_spare()
  }

  #[inline]
  fn trim_spare(&self) -> usize {
    MpscSeg::trim_spare(self)
  }
}

/// Unbounded MPSC queue that gives each producer thread its own [`MpscSeg`] lane.
///
/// Construction allocates only the fixed lane array (inside the channel's
/// `Arc`). Both the lane shell and its first block are allocated on that lane's
/// first push, so an unused channel holds neither. A first push therefore pays
/// two allocations (the shell, then the block); steady state pays none.
pub struct MpscShardSeg<T> {
  /// Lazily installed lane table shared with the other shard flavor.
  shard: Shard<MpscSeg<T, LANE_SPARE>>,
  /// Consumer round-robin cursor; the lane that last produced a message.
  cursor: CachePad<Cell<usize>>,
  /// Messages the consumer has popped from each lane. A lane is drained when
  /// this equals its [`MpscSeg::push_cnt`], so the scan skips it without
  /// touching the lane's block cursor. Consumer-owned, one cache line.
  popped: CachePad<[Cell<u64>; SHARD_CNT]>,
}

// SAFETY: every lane is an independent `MpscSeg` whose `Send`/`Sync` contract
// holds for `T: Send`; the shard array only adds routing.
unsafe impl<T: Send> Send for MpscShardSeg<T> {}
// SAFETY: producers only set bits in `used` (monotonic `fetch_or`) and push into
// their own lane, and the single consumer is the sole mutator of `cursor` and
// `popped`, so the shared state is race-free even though those hold `Cell`.
unsafe impl<T: Send> Sync for MpscShardSeg<T> {}

impl<T> MpscShardSeg<T> {
  /// Constructs an empty sharded queue with no message blocks allocated yet.
  pub fn new() -> Self {
    Self {
      shard: Shard::new(),
      cursor: CachePad::new(Cell::new(0)),
      popped: CachePad::new(from_fn(|_| Cell::new(0))),
    }
  }

  /// Frees every installed lane's cached spare blocks and returns the count.
  pub fn trim_spare(&self) -> usize {
    self.shard.trim_spare()
  }

  /// Pops one message from lane `i` and records it; `None` leaves the count
  /// untouched, so a claimed-but-unwritten slot is retried on the next scan.
  #[inline]
  fn pop_at(&self, lane: &MpscSeg<T, LANE_SPARE>, i: usize) -> Option<T> {
    // SAFETY: the shard owns one consumer per lane.
    let v = unsafe { lane.try_pop() }?;
    let p = self.popped[i].get();
    self.popped[i].set(p.wrapping_add(1));
    Some(v)
  }
}

impl<T> fmt::Debug for MpscShardSeg<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    debug_shard(f, "MpscShardSeg", self.shard.used())
  }
}

impl<T> Default for MpscShardSeg<T> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl<T> RawQueue for MpscShardSeg<T> {
  type Item = T;
  const IS_BOUNDED: bool = false;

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
    // Probe the lane that last yielded first, so a hot lane stays O(1) even when
    // it sits behind idle lanes; only the other lanes pay the drained check.
    let cur = self.cursor.get() & SHARD_MASK;
    scan_used_hot(
      used,
      cur,
      |i| {
        self
          .shard
          .lane_loaded(i)
          .and_then(|lane| self.pop_at(lane, i))
      },
      |i| {
        let lane = self.shard.lane_loaded(i)?;
        // One relaxed load replaces the lane's block-cursor probe when the lane
        // published nothing since the consumer drained it.
        if lane.push_cnt() == self.popped[i].get() {
          return None;
        }
        let v = self.pop_at(lane, i)?;
        self.cursor.set(i);
        Some(v)
      },
    )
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

impl<T> RawSelectQueue for MpscShardSeg<T> {
  type Token = u8;

  #[inline]
  unsafe fn try_select(&self) -> Option<Self::Token> {
    let used = self.shard.used();
    let cur = self.cursor.get() & SHARD_MASK;
    scan_used_hot(
      used,
      cur,
      |i| {
        self
          .shard
          .lane_loaded(i)
          // SAFETY: the shard owns one consumer per lane.
          .is_some_and(|lane| unsafe { lane.try_select() }.is_some())
          .then_some(i as u8)
      },
      |i| {
        let lane = self.shard.lane_loaded(i)?;
        if lane.push_cnt() == self.popped[i].get() {
          return None;
        }
        // SAFETY: the shard owns one consumer per lane.
        unsafe { lane.try_select() }.is_some().then_some(i as u8)
      },
    )
  }

  #[inline]
  unsafe fn read_token(&self, token: Self::Token) -> T {
    let idx = token as usize;
    debug_assert!(idx < SHARD_CNT);
    // SAFETY: the token came from `try_select` on this single consumer, so the
    // selected lane was installed and still holds the ready message.
    let Some(lane) = self.shard.lane_loaded(idx) else {
      debug_assert!(false, "selected lane must be installed");
      // SAFETY: `token` came from `try_select` on this single consumer.
      unsafe { unreachable_unchecked() }
    };
    let Some(item) = self.pop_at(lane, idx) else {
      debug_assert!(false, "MpscShardSeg token must read valid item");
      // SAFETY: `token` came from `try_select` on this single consumer.
      unsafe { unreachable_unchecked() }
    };
    item
  }
}

impl<T> MultiProducer for MpscShardSeg<T> {}
