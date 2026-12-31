//! Measures the resident memory of an idle hio channel.
//!
//! Run with `cargo run -p hio_chan --example mem_audit`. The example installs a
//! counting allocator, so the printed numbers are exact allocation events, not
//! an RSS sample: they do not depend on the host page-cache state.
//!
//! Three quantities are reported per channel:
//!
//! - constructor: heap blocks allocated before any message is sent;
//! - one send: extra heap a single message allocates (a block per used lane);
//! - after drain: heap still held after the message was received, which is the
//!   block the queue keeps as its spare.
//!
//! `size_of` is printed separately for the inline part. The heap part dominates
//! for bounded rings and message blocks; the inline part dominates the handle
//! and the shard lane array.

#![expect(
  clippy::disallowed_macros,
  reason = "the example prints its measurements"
)]
#![expect(
  clippy::disallowed_methods,
  reason = "the example runs producer threads to show per-lane block allocation"
)]

use std::{
  alloc::{GlobalAlloc, Layout, System},
  mem::size_of,
  sync::atomic::{AtomicIsize, AtomicUsize, Ordering},
  thread,
};

use hio_chan::{
  MRx, MTx, NullQueue, Rx, Tx, mpmc, mpsc, oneshot,
  select::{Select, SelectMode},
  shared::ChanShared,
  spsc,
};
use hio_queue::{
  MpmcRing, MpmcSeg, MpmcShardSeg, MpscRing, MpscSeg, MpscShardSeg, OneshotRx, OneshotTx, SpscRing,
  SpscSeg,
};

/// Counts every allocation the process makes, so a scope can be measured exactly.
struct Counting;

static LIVE: AtomicIsize = AtomicIsize::new(0);
static ALLOC_CNT: AtomicUsize = AtomicUsize::new(0);
static DEALLOC_CNT: AtomicUsize = AtomicUsize::new(0);

// SAFETY: every method forwards to `System` with the caller's layout and keeps
// the counters in step with the blocks `System` actually handed out.
unsafe impl GlobalAlloc for Counting {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    // SAFETY: forwarding the caller's layout to the system allocator.
    let p = unsafe { System.alloc(layout) };
    if !p.is_null() {
      LIVE.fetch_add(layout.size() as isize, Ordering::Relaxed);
      ALLOC_CNT.fetch_add(1, Ordering::Relaxed);
    }
    p
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    // SAFETY: forwarding the caller's layout to the system allocator.
    let p = unsafe { System.alloc_zeroed(layout) };
    if !p.is_null() {
      LIVE.fetch_add(layout.size() as isize, Ordering::Relaxed);
      ALLOC_CNT.fetch_add(1, Ordering::Relaxed);
    }
    p
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: `ptr` came from this allocator with the same layout.
    unsafe { System.dealloc(ptr, layout) };
    LIVE.fetch_sub(layout.size() as isize, Ordering::Relaxed);
    DEALLOC_CNT.fetch_add(1, Ordering::Relaxed);
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    // SAFETY: `ptr` came from this allocator with the same layout.
    let p = unsafe { System.realloc(ptr, layout, new_size) };
    if !p.is_null() {
      LIVE.fetch_add(
        new_size as isize - layout.size() as isize,
        Ordering::Relaxed,
      );
      ALLOC_CNT.fetch_add(1, Ordering::Relaxed);
    }
    p
  }
}

#[global_allocator]
static ALLOC: Counting = Counting;

#[derive(Clone, Copy)]
struct Snap {
  live: isize,
  alloc: usize,
}

fn snap() -> Snap {
  Snap {
    live: LIVE.load(Ordering::Relaxed),
    alloc: ALLOC_CNT.load(Ordering::Relaxed),
  }
}

/// Prints the heap cost of a constructor, a first send, and the retained spare.
///
/// The closure builds the channel, sends one value, receives it, and returns the
/// endpoints; each phase is snapshotted before any printing, because `println!`
/// itself allocates and would distort the live-byte reading.
macro_rules! case {
  ($name:literal, $send:expr) => {{
    let base = snap();
    let (tx, rx) = $send;
    let built = snap();
    tx.try_send(7u64).expect("empty queue accepts");
    let sent = snap();
    assert_eq!(rx.try_recv().expect("just sent"), 7u64);
    let drained = snap();
    drop((tx, rx));
    let freed = snap();
    println!(
      "{:<20} ctor {:>3} blk {:>6} B | 1st send {:>2} blk {:>6} B | after drain {:>6} B | after drop {:>4} B",
      $name,
      built.alloc - base.alloc,
      built.live - base.live,
      sent.alloc - built.alloc,
      sent.live - built.live,
      drained.live - base.live,
      freed.live - base.live
    );
    assert_eq!(freed.live, base.live, "channel leaked heap");
  }};
}

fn main() {
  println!("payload = u64, capacities = 100 when bounded\n");
  println!("== inline size (`size_of`)");
  macro_rules! sz {
    ($($t:ty),* $(,)?) => {$(
      println!("  {:<58} {:>5} B", stringify!($t), size_of::<$t>());
    )*};
  }
  sz!(
    SpscRing<u64>,
    SpscSeg<u64>,
    MpscRing<u64>,
    MpscSeg<u64>,
    MpscSeg<u64, 1>,
    MpscShardSeg<u64>,
    MpmcRing<u64>,
    MpmcSeg<u64>,
    MpmcSeg<u64, 2>,
    MpmcShardSeg<u64>,
    OneshotTx<u64>,
    OneshotRx<u64>,
    NullQueue,
    mpsc::Seg<u64>,
    mpsc::SegFifo<u64>,
    mpmc::Seg<u64>,
    mpmc::SegFifo<u64>,
    mpsc::Ring<u64>,
    mpmc::Ring<u64>,
    spsc::Ring<u64>,
    ChanShared<mpsc::Seg<u64>>,
    ChanShared<mpmc::Seg<u64>>,
    ChanShared<mpsc::Ring<u64>>,
    ChanShared<mpmc::Ring<u64>>,
    ChanShared<spsc::Ring<u64>>,
    Tx<spsc::Ring<u64>>,
    Rx<spsc::Ring<u64>>,
    MTx<mpsc::Ring<u64>>,
    Rx<mpsc::Ring<u64>>,
    MTx<mpsc::Seg<u64>>,
    Rx<mpsc::Seg<u64>>,
    MTx<mpmc::Seg<u64>>,
    MRx<mpmc::Seg<u64>>,
    Select<'static>,
  );

  println!("\n== construction, one send, retained spare");
  case!("spsc ring(100)", spsc::bounded_block::<u64>(100));
  case!("spsc seg", spsc::unbounded_block::<u64>());
  case!("mpsc ring(100)", mpsc::bounded_block::<u64>(100));
  case!("mpsc seg shard", mpsc::unbounded_block::<u64>());
  case!("mpsc seg fifo", mpsc::unbounded_block_fifo::<u64>());
  case!("mpmc ring(100)", mpmc::bounded_block::<u64>(100));
  case!("mpmc seg shard", mpmc::unbounded_block::<u64>());
  case!("mpmc seg fifo", mpmc::unbounded_block_fifo::<u64>());
  let base = snap();
  let (h, rx) = mpsc::null_block();
  let built = snap();
  drop((h, rx));
  let freed = snap();
  println!(
    "mpsc null            ctor {:>3} blk {:>6} B | after drop {:>4} B",
    built.alloc - base.alloc,
    built.live - base.live,
    freed.live - base.live
  );
  assert_eq!(freed.live, base.live, "null channel leaked heap");

  let base = snap();
  let (tx, rx) = oneshot::channel::<u64>();
  let built = snap();
  tx.send(7u64).expect("first send");
  let sent = snap();
  assert_eq!(rx.recv().expect("just sent"), 7u64);
  let freed = snap();
  println!(
    "oneshot              ctor {:>3} blk {:>6} B | 1st send {:>2} blk {:>6} B | after recv {:>4} B",
    built.alloc - base.alloc,
    built.live - base.live,
    sent.alloc - built.alloc,
    sent.live - built.live,
    freed.live - base.live
  );
  assert_eq!(freed.live, base.live, "oneshot leaked heap");

  // Two producer threads use two lanes; each lane allocates its first block
  // only when it actually sends, so the unused 14 lanes stay block-free.
  let base = snap();
  let (tx, rx) = mpsc::unbounded_block::<u64>();
  let built = snap();
  // The two producers run one after the other: the counters are process-wide, so
  // concurrent sends would mix their allocations into one reading.
  let t1 = {
    let tx = tx.clone();
    thread::spawn(move || {
      let b = snap();
      tx.try_send(1).expect("accepts");
      let a = snap();
      (a.alloc - b.alloc, a.live - b.live)
    })
  };
  let first = t1.join().unwrap();
  let t2 = {
    let tx = tx.clone();
    thread::spawn(move || {
      let b = snap();
      tx.try_send(2).expect("accepts");
      let a = snap();
      (a.alloc - b.alloc, a.live - b.live)
    })
  };
  let lane_li = (first, t2.join().unwrap());
  let mut got = [
    rx.try_recv().expect("first"),
    rx.try_recv().expect("second"),
  ];
  got.sort_unstable();
  assert_eq!(got, [1, 2]);
  drop((tx, rx));
  let freed = snap();
  println!(
    "\n== mpsc seg shard, two producer threads\n  ctor {} blk {} B | lane blocks {} blk/{} B + {} blk/{} B | after drop {} B",
    built.alloc - base.alloc,
    built.live - base.live,
    lane_li.0.0,
    lane_li.0.1,
    lane_li.1.0,
    lane_li.1.1,
    freed.live - base.live
  );
  assert_eq!(freed.live, base.live, "shard leaked heap");

  let base = snap();
  let (tx, rx) = mpmc::unbounded_block::<u64>();
  let built = snap();
  // The two producers run one after the other: the counters are process-wide, so
  // concurrent sends would mix their allocations into one reading.
  let t1 = {
    let tx = tx.clone();
    thread::spawn(move || {
      let b = snap();
      tx.try_send(1).expect("accepts");
      let a = snap();
      (a.alloc - b.alloc, a.live - b.live)
    })
  };
  let first = t1.join().unwrap();
  let t2 = {
    let tx = tx.clone();
    thread::spawn(move || {
      let b = snap();
      tx.try_send(2).expect("accepts");
      let a = snap();
      (a.alloc - b.alloc, a.live - b.live)
    })
  };
  let lane_li = (first, t2.join().unwrap());
  let mut got = [
    rx.try_recv().expect("first"),
    rx.try_recv().expect("second"),
  ];
  got.sort_unstable();
  assert_eq!(got, [1, 2]);
  drop((tx, rx));
  let freed = snap();
  println!(
    "== mpmc seg shard, two producer threads\n  ctor {} blk {} B | lane blocks {} blk/{} B + {} blk/{} B | after drop {} B",
    built.alloc - base.alloc,
    built.live - base.live,
    lane_li.0.0,
    lane_li.0.1,
    lane_li.1.0,
    lane_li.1.1,
    freed.live - base.live
  );
  assert_eq!(freed.live, base.live, "shard leaked heap");

  // Select keeps a Vec of slots plus one shared `SelState` box; `new` allocates
  // the state, and each `add` may grow the slot Vec.
  let base = snap();
  let chan_li: Vec<_> = (0..4).map(|_| mpmc::bounded_block::<u64>(8)).collect();
  let chans = snap();
  let mut sel = Select::new(SelectMode::Rr);
  let built = snap();
  for (_tx, rx) in &chan_li {
    sel.add(rx).expect("add");
  }
  let added = snap();
  println!(
    "\n== select\n  four mpmc ring(8) channels {} B | inline {} B | new {} blk {} B | 4 adds {} blk {} B | total heap {} B",
    chans.live - base.live,
    size_of::<Select<'_>>(),
    built.alloc - chans.alloc,
    built.live - chans.live,
    added.alloc - built.alloc,
    added.live - built.live,
    added.live - chans.live
  );
  drop(sel);
  let unbound = snap();
  println!(
    "  after dropping the selector only {} B (receiver bindings still hold the shared state)",
    unbound.live - chans.live
  );
  drop(chan_li);
  let freed = snap();
  println!("  after dropping the channels {} B", freed.live - base.live);
  assert_eq!(freed.live, base.live, "select leaked heap");
}
