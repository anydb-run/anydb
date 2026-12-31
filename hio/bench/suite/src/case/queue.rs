//! Lock-free queue scenarios: the `hio_queue` rings against
//! `crossbeam-queue`.
//!
//! A queue is the primitive below every channel, so the scenes measure the raw
//! enqueue/dequeue path without the blocking, select or wake layers of the
//! channel suite: one-thread round trips, a single producer/consumer pair
//! crossing a core boundary, and a symmetric four-way fan-out. Every scene
//! keeps the payload and capacity identical on both implementations.

use std::{
  hint::{black_box, spin_loop},
  sync::Arc,
  thread::yield_now,
};

use hio_queue::{MpmcRing, MpmcSeg, OneSpsc, RawQueue, SpscRing, SpscSeg};

use super::chan::pool;
use crate::{
  Registry, RowMeta,
  base::{SyncCase, Work},
  lib_meta::META_HIO_QUEUE,
};

/// Capacity of the bounded round-trip scenes.
const CAP: usize = 1024;
/// Capacity of the capacity-one ping-pong scene.
const ONE_CAP: usize = 1;
/// Messages one cross-thread probe moves.
///
/// Cross-thread scenes register as fixed-work cases: one timed sample is one
/// batch, so the median and the tail describe a batch instead of mixing a
/// message with one work-pool hand-off.
const XTHREAD_BATCH: u64 = 1 << 16;
/// Producers and consumers of the symmetric fan-out scene.
const FAN: usize = 4;
/// Missing-probe count before a spinning producer or consumer yields.
const YIELD_MASK: u32 = 0x3f;

/// Backs a spin-wait off after [`YIELD_MASK`] consecutive misses.
#[inline]
fn backoff(miss: &mut u32) {
  *miss = (*miss).wrapping_add(1);
  if *miss & YIELD_MASK == 0 {
    yield_now();
  } else {
    spin_loop();
  }
}
// A fan-out batch needs one free pool worker per producer and per consumer;
// with fewer threads the producers could occupy the whole pool and starve the
// consumers that must drain them.
const _: () = assert!(pool::POOL_THREAD_CNT >= FAN * 2);

/// `crossbeam-queue` rows.
#[cfg(feature = "bench-queue")]
const META_CROSSBEAM_QUEUE: RowMeta =
  RowMeta::new("crossbeam-queue 0.3", "bench-queue", 0, "none", false);
/// `rtrb` rows.
#[cfg(feature = "bench-rtrb")]
const META_RTRB: RowMeta = RowMeta::new("rtrb 0.4", "bench-rtrb", 0, "none", false);

/// Queue contract shared by every measured implementation.
trait Ring: Send + Sync + 'static {
  /// Implementation name stamped into the result row.
  const IMP: &'static str;

  /// Builds an empty ring of `cap` logical slots.
  fn new(cap: usize) -> Self;

  /// Enqueues one item and reports whether the ring accepted it.
  fn push(&self, item: u64) -> bool;

  /// Dequeues one item when the ring is not empty.
  fn pop(&self) -> Option<u64>;
}

impl Ring for SpscRing<u64> {
  const IMP: &'static str = "hio-spsc";

  #[inline]
  fn new(cap: usize) -> Self {
    Self::new(cap)
  }

  #[inline]
  fn push(&self, item: u64) -> bool {
    // SAFETY: the benchmark scene is the only producer of this ring.
    unsafe { self.try_push_one(item) }.is_ok()
  }

  #[inline]
  fn pop(&self) -> Option<u64> {
    // SAFETY: the benchmark scene is the only consumer of this ring.
    unsafe { RawQueue::try_pop(self) }
  }
}

impl Ring for MpmcRing<u64> {
  const IMP: &'static str = "hio-mpmc";

  #[inline]
  fn new(cap: usize) -> Self {
    Self::new(cap)
  }

  #[inline]
  fn push(&self, item: u64) -> bool {
    // Retry a lost claim race like `crossbeam::ArrayQueue::push`; only a
    // genuinely full ring may report `false`, otherwise the scene would count
    // contention as a full ring and yield on the first CAS miss.
    // SAFETY: the MPMC ring admits any producer.
    unsafe { self.try_push(item) }.is_ok()
  }

  #[inline]
  fn pop(&self) -> Option<u64> {
    // SAFETY: the MPMC ring admits any consumer.
    unsafe { RawQueue::try_pop(self) }
  }
}

impl Ring for OneSpsc<u64> {
  const IMP: &'static str = "hio-one";

  #[inline]
  fn new(_cap: usize) -> Self {
    Self::new()
  }

  #[inline]
  fn push(&self, item: u64) -> bool {
    // SAFETY: the benchmark scene is the only producer of this slot.
    unsafe { self.try_push_one(item) }.is_ok()
  }

  #[inline]
  fn pop(&self) -> Option<u64> {
    // SAFETY: the benchmark scene is the only consumer of this slot.
    unsafe { RawQueue::try_pop(self) }
  }
}

impl Ring for SpscSeg<u64> {
  const IMP: &'static str = "hio-spsc-seg";

  #[inline]
  fn new(_cap: usize) -> Self {
    Self::new()
  }

  #[inline]
  fn push(&self, item: u64) -> bool {
    // SAFETY: the benchmark scene is the only producer of this segment queue.
    unsafe { SpscSeg::push(self, item) };
    true
  }

  #[inline]
  fn pop(&self) -> Option<u64> {
    // SAFETY: the benchmark scene is the only consumer of this segment queue.
    unsafe { RawQueue::try_pop(self) }
  }
}

impl Ring for MpmcSeg<u64> {
  const IMP: &'static str = "hio-mpmc-seg";

  #[inline]
  fn new(_cap: usize) -> Self {
    Self::new()
  }

  #[inline]
  fn push(&self, item: u64) -> bool {
    self.push(item);
    true
  }

  #[inline]
  fn pop(&self) -> Option<u64> {
    // SAFETY: the MPMC segment queue admits any consumer.
    unsafe { RawQueue::try_pop(self) }
  }
}

#[cfg(feature = "bench-queue")]
impl Ring for crossbeam_queue::ArrayQueue<u64> {
  const IMP: &'static str = "crossbeam";

  #[inline]
  fn new(cap: usize) -> Self {
    Self::new(cap)
  }

  #[inline]
  fn push(&self, item: u64) -> bool {
    self.push(item).is_ok()
  }

  #[inline]
  fn pop(&self) -> Option<u64> {
    Self::pop(self)
  }
}

#[cfg(feature = "bench-queue")]
impl Ring for crossbeam_queue::SegQueue<u64> {
  const IMP: &'static str = "crossbeam-seg";

  #[inline]
  fn new(_cap: usize) -> Self {
    Self::new()
  }

  #[inline]
  fn push(&self, item: u64) -> bool {
    self.push(item);
    true
  }

  #[inline]
  fn pop(&self) -> Option<u64> {
    Self::pop(self)
  }
}

/// One-thread push/pop round trip.
///
/// A full ring drops the oldest probe and retries, so the same body covers a
/// capacity-one ping-pong and a ring that never fills.
struct Round<Q: Ring>(Q);

impl<Q: Ring> Round<Q> {
  /// Builds one ring of the scene capacity.
  fn new() -> Self {
    Self::with_cap(CAP)
  }

  /// Builds one ring of `cap` logical slots.
  fn with_cap(cap: usize) -> Self {
    Self(Q::new(cap))
  }
}

impl<Q: Ring> SyncCase for Round<Q> {
  const NAME: &'static str = Q::IMP;

  #[inline]
  fn run(&mut self, iter: u64) -> u64 {
    for i in 0..iter {
      loop {
        if self.0.push(i) {
          break;
        }
        black_box(self.0.pop());
      }
      black_box(self.0.pop());
    }
    iter
  }
}

/// Single producer and single consumer on two threads.
struct XThread<Q: Ring> {
  /// Ring rebuilt before every timed sample.
  ring: Option<Arc<Q>>,
}

impl<Q: Ring> XThread<Q> {
  /// Builds an empty scene; `prep` allocates the ring.
  fn new() -> Self {
    Self { ring: None }
  }
}

impl<Q: Ring> SyncCase for XThread<Q> {
  const NAME: &'static str = Q::IMP;

  fn prep(&mut self) {
    self.ring = Some(Arc::new(Q::new(CAP)));
  }

  fn run(&mut self, _iter: u64) -> u64 {
    let ring = self.ring.take().expect("XThread::prep ran");
    // The producer runs on the process-wide pool, so a timed batch only pays
    // one job hand-off instead of a thread creation; the consumer stays on the
    // measuring thread and the queue still crosses the core boundary.
    let producer = {
      let ring = Arc::clone(&ring);
      pool::spawn(move || {
        let mut miss = 0_u32;
        for i in 0..XTHREAD_BATCH {
          while !ring.push(i) {
            backoff(&mut miss);
          }
        }
      })
    };
    let mut sum = 0_u64;
    let mut miss = 0_u32;
    for _ in 0..XTHREAD_BATCH {
      loop {
        if let Some(val) = ring.pop() {
          sum = sum.wrapping_add(val);
          break;
        }
        backoff(&mut miss);
      }
    }
    producer.recv();
    black_box(sum);
    XTHREAD_BATCH
  }
}

/// Symmetric producer/consumer fan-out across two core boundaries.
struct Fan<Q: Ring> {
  /// Ring rebuilt before every timed sample.
  ring: Option<Arc<Q>>,
}

impl<Q: Ring> Fan<Q> {
  /// Builds an empty scene; `prep` allocates the ring.
  fn new() -> Self {
    Self { ring: None }
  }
}

impl<Q: Ring> SyncCase for Fan<Q> {
  const NAME: &'static str = Q::IMP;

  fn prep(&mut self) {
    self.ring = Some(Arc::new(Q::new(CAP)));
  }

  fn run(&mut self, _iter: u64) -> u64 {
    let ring = self.ring.take().expect("Fan::prep ran");
    let per = XTHREAD_BATCH / FAN as u64;
    let mut prod_li = Vec::with_capacity(FAN);
    for _ in 0..FAN {
      prod_li.push({
        let ring = Arc::clone(&ring);
        pool::spawn(move || {
          let mut miss = 0_u32;
          for i in 0..per {
            while !ring.push(i) {
              backoff(&mut miss);
            }
          }
        })
      });
    }
    let mut cons_li = Vec::with_capacity(FAN);
    for _ in 0..FAN {
      cons_li.push({
        let ring = Arc::clone(&ring);
        pool::spawn(move || {
          let mut sum = 0_u64;
          let mut miss = 0_u32;
          for _ in 0..per {
            loop {
              if let Some(val) = ring.pop() {
                sum = sum.wrapping_add(val);
                break;
              }
              backoff(&mut miss);
            }
          }
          sum
        })
      });
    }
    for join in prod_li {
      join.recv();
    }
    for join in cons_li {
      black_box(join.recv());
    }
    XTHREAD_BATCH
  }
}

/// `rtrb` one-thread push/pop round trip.
///
/// `rtrb` exposes split producer and consumer handles instead of one shared
/// queue, so the generic [`Ring`] body cannot drive it. The loop keeps the
/// same semantics: a full ring drops the oldest probe and retries.
#[cfg(feature = "bench-rtrb")]
struct RtrbRound {
  /// Producer end owned by the measuring thread.
  prod: rtrb::Producer<u64>,
  /// Consumer end owned by the measuring thread.
  cons: rtrb::Consumer<u64>,
}

#[cfg(feature = "bench-rtrb")]
impl RtrbRound {
  /// Builds an empty ring of `cap` logical slots.
  fn new(cap: usize) -> Self {
    let (prod, cons) = rtrb::RingBuffer::new(cap);
    Self { prod, cons }
  }
}

#[cfg(feature = "bench-rtrb")]
impl SyncCase for RtrbRound {
  const NAME: &'static str = "rtrb";

  #[inline]
  fn run(&mut self, iter: u64) -> u64 {
    for i in 0..iter {
      while self.prod.push(i).is_err() {
        let _ = black_box(self.cons.pop());
      }
      let _ = black_box(self.cons.pop());
    }
    iter
  }
}

/// Split halves of an `rtrb` ring.
#[cfg(feature = "bench-rtrb")]
type RtrbPair = (rtrb::Producer<u64>, rtrb::Consumer<u64>);

/// `rtrb` single producer and single consumer on two threads.
#[cfg(feature = "bench-rtrb")]
struct RtrbXThread {
  /// Ring halves rebuilt before every timed sample.
  pair: Option<RtrbPair>,
}

#[cfg(feature = "bench-rtrb")]
impl RtrbXThread {
  /// Builds an empty scene; `prep` allocates the ring.
  fn new() -> Self {
    Self { pair: None }
  }
}

#[cfg(feature = "bench-rtrb")]
impl SyncCase for RtrbXThread {
  const NAME: &'static str = "rtrb";

  fn prep(&mut self) {
    self.pair = Some(rtrb::RingBuffer::new(CAP));
  }

  fn run(&mut self, _iter: u64) -> u64 {
    let (mut prod, mut cons) = self.pair.take().expect("RtrbXThread::prep ran");
    let producer = pool::spawn(move || {
      let mut miss = 0_u32;
      for i in 0..XTHREAD_BATCH {
        while prod.push(i).is_err() {
          backoff(&mut miss);
        }
      }
    });
    let mut sum = 0_u64;
    let mut miss = 0_u32;
    for _ in 0..XTHREAD_BATCH {
      loop {
        if let Ok(val) = cons.pop() {
          sum = sum.wrapping_add(val);
          break;
        }
        backoff(&mut miss);
      }
    }
    producer.recv();
    black_box(sum);
    XTHREAD_BATCH
  }
}

/// Registers every queue scene of the available implementations.
pub(crate) fn reg(reg: &mut Registry) {
  let unit_round = vec![("bound", CAP as u64)];
  reg.set_meta(META_HIO_QUEUE);
  reg.sync(
    "queue/spsc_round_b1024",
    Work::Msg,
    unit_round.clone(),
    Round::<SpscRing<u64>>::new,
  );
  reg.sync(
    "queue/mpmc_round_b1024",
    Work::Msg,
    unit_round.clone(),
    Round::<MpmcRing<u64>>::new,
  );
  reg.sync(
    "queue/one_round",
    Work::Msg,
    vec![("bound", ONE_CAP as u64)],
    || Round::<OneSpsc<u64>>::with_cap(ONE_CAP),
  );
  reg.sync_once(
    "queue/spsc_xthread_b1024",
    Work::Msg,
    vec![
      ("bound", CAP as u64),
      ("batch", XTHREAD_BATCH),
      ("producer", 1),
      ("consumer", 1),
    ],
    XThread::<SpscRing<u64>>::new,
  );
  reg.sync_once(
    "queue/mpmc_xthread4_b1024",
    Work::Msg,
    vec![
      ("bound", CAP as u64),
      ("batch", XTHREAD_BATCH),
      ("producer", FAN as u64),
      ("consumer", FAN as u64),
    ],
    Fan::<MpmcRing<u64>>::new,
  );
  let unit_seg = vec![("bound", 0)];
  reg.sync(
    "queue/spsc_seg_round",
    Work::Msg,
    unit_seg.clone(),
    Round::<SpscSeg<u64>>::new,
  );
  reg.sync(
    "queue/mpmc_seg_round",
    Work::Msg,
    unit_seg,
    Round::<MpmcSeg<u64>>::new,
  );
  reg.sync_once(
    "queue/spsc_seg_xthread",
    Work::Msg,
    vec![
      ("bound", 0),
      ("batch", XTHREAD_BATCH),
      ("producer", 1),
      ("consumer", 1),
    ],
    XThread::<SpscSeg<u64>>::new,
  );
  reg.sync_once(
    "queue/mpmc_seg_xthread4",
    Work::Msg,
    vec![
      ("bound", 0),
      ("batch", XTHREAD_BATCH),
      ("producer", FAN as u64),
      ("consumer", FAN as u64),
    ],
    Fan::<MpmcSeg<u64>>::new,
  );

  #[cfg(feature = "bench-queue")]
  {
    reg.set_meta(META_CROSSBEAM_QUEUE);
    reg.sync(
      "queue/spsc_round_b1024",
      Work::Msg,
      unit_round.clone(),
      Round::<crossbeam_queue::ArrayQueue<u64>>::new,
    );
    reg.sync(
      "queue/mpmc_round_b1024",
      Work::Msg,
      unit_round,
      Round::<crossbeam_queue::ArrayQueue<u64>>::new,
    );
    reg.sync(
      "queue/one_round",
      Work::Msg,
      vec![("bound", ONE_CAP as u64)],
      // `ArrayQueue` honours the requested capacity, so the capacity-one row
      // must build a one-slot ring instead of reusing the 1024-slot default.
      || Round::<crossbeam_queue::ArrayQueue<u64>>::with_cap(ONE_CAP),
    );
    reg.sync_once(
      "queue/spsc_xthread_b1024",
      Work::Msg,
      vec![
        ("bound", CAP as u64),
        ("batch", XTHREAD_BATCH),
        ("producer", 1),
        ("consumer", 1),
      ],
      XThread::<crossbeam_queue::ArrayQueue<u64>>::new,
    );
    reg.sync_once(
      "queue/mpmc_xthread4_b1024",
      Work::Msg,
      vec![
        ("bound", CAP as u64),
        ("batch", XTHREAD_BATCH),
        ("producer", FAN as u64),
        ("consumer", FAN as u64),
      ],
      Fan::<crossbeam_queue::ArrayQueue<u64>>::new,
    );
    reg.sync(
      "queue/spsc_seg_round",
      Work::Msg,
      vec![("bound", 0)],
      Round::<crossbeam_queue::SegQueue<u64>>::new,
    );
    reg.sync(
      "queue/mpmc_seg_round",
      Work::Msg,
      vec![("bound", 0)],
      Round::<crossbeam_queue::SegQueue<u64>>::new,
    );
    reg.sync_once(
      "queue/spsc_seg_xthread",
      Work::Msg,
      vec![
        ("bound", 0),
        ("batch", XTHREAD_BATCH),
        ("producer", 1),
        ("consumer", 1),
      ],
      XThread::<crossbeam_queue::SegQueue<u64>>::new,
    );
    reg.sync_once(
      "queue/mpmc_seg_xthread4",
      Work::Msg,
      vec![
        ("bound", 0),
        ("batch", XTHREAD_BATCH),
        ("producer", FAN as u64),
        ("consumer", FAN as u64),
      ],
      Fan::<crossbeam_queue::SegQueue<u64>>::new,
    );
  }
  #[cfg(feature = "bench-rtrb")]
  {
    reg.set_meta(META_RTRB);
    reg.sync(
      "queue/spsc_round_b1024",
      Work::Msg,
      vec![("bound", CAP as u64)],
      || RtrbRound::new(CAP),
    );
    reg.sync_once(
      "queue/spsc_xthread_b1024",
      Work::Msg,
      vec![
        ("bound", CAP as u64),
        ("batch", XTHREAD_BATCH),
        ("producer", 1),
        ("consumer", 1),
      ],
      RtrbXThread::new,
    );
  }
  reg.set_meta(RowMeta::default());
}
