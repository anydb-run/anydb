//! Concurrency, ordering and recycling tests for the sharded unbounded MPMC queue.
//!
//! `MpmcShardSeg` routes each producer thread to its own `MpmcSeg` lane and lets
//! every consumer scan all lanes. The coverage therefore focuses on the routing
//! contract a single `MpmcSeg` test cannot express: producer lane collisions,
//! per-producer FIFO with one consumer, exact delivery with many consumers,
//! select tokens across lanes, spare trimming and drop of unread values.

#![expect(
  clippy::disallowed_methods,
  reason = "the test drives real producer and consumer threads across cores"
)]
#[path = "support/raw.rs"]
mod raw;

use core::sync::atomic::{AtomicUsize, Ordering};
use std::{env, sync::Arc, thread, time::Duration};

use hio_queue::{MpmcShardSeg, RawQueue, RawSelectQueue};
use raw::*;

/// Tag stride wide enough for every sequence number a test sends.
const STRIDE: u64 = 1_000_000;

/// Encodes producer and sequence into one value.
#[inline]
fn tag(prod: usize, seq: usize) -> u64 {
  prod as u64 * STRIDE + seq as u64
}

/// Decodes a value back into producer and sequence.
#[inline]
fn untag(v: u64) -> (usize, usize) {
  ((v / STRIDE) as usize, (v % STRIDE) as usize)
}

/// Runs one bounded producer set and returns the queue plus join handles.
fn spawn_producers(
  q: &Arc<MpmcShardSeg<u64>>,
  prod_cnt: usize,
  per_prod: usize,
) -> Vec<thread::JoinHandle<()>> {
  (0..prod_cnt)
    .map(|p| {
      let q = Arc::clone(q);
      thread::spawn(move || {
        for i in 0..per_prod {
          assert!(q.t_push(tag(p, i)).is_ok());
        }
      })
    })
    .collect()
}

#[test]
fn shard_single_consumer_keeps_per_producer_fifo() {
  // More threads than lanes exercises the masked-lane collision path; colliding
  // producers share one MpmcSeg, which still orders each producer's pushes.
  let prod_cnt = if cfg!(miri) { 17 } else { 20 };
  let per_prod = if cfg!(miri) { 4 } else { 5_000 };
  let q = Arc::new(MpmcShardSeg::new());
  let prod_li = spawn_producers(&q, prod_cnt, per_prod);
  let total = prod_cnt * per_prod;
  let mut seen = vec![0usize; prod_cnt];
  let mut got = 0usize;
  while got < total {
    if let Some(v) = q.t_pop() {
      let (p, s) = untag(v);
      assert_eq!(s, seen[p], "producer {p} out of order");
      seen[p] += 1;
      got += 1;
    } else {
      thread::yield_now();
    }
  }
  for h in prod_li {
    h.join().expect("join producer");
  }
  assert!(q.t_pop().is_none());
  assert_eq!(q.len(), 0);
}

#[test]
fn shard_many_consumers_keep_exact_delivery() {
  let prod_cnt = if cfg!(miri) { 3 } else { 8 };
  let cons_cnt = if cfg!(miri) { 2 } else { 8 };
  let per_prod = if cfg!(miri) { 4 } else { 2_000 };
  let q = Arc::new(MpmcShardSeg::new());
  let prod_li = spawn_producers(&q, prod_cnt, per_prod);
  let total = prod_cnt * per_prod;
  let got = Arc::new(AtomicUsize::new(0));
  let cons_li: Vec<_> = (0..cons_cnt)
    .map(|_| {
      let q = Arc::clone(&q);
      let got = Arc::clone(&got);
      thread::spawn(move || {
        let mut val_li = Vec::new();
        loop {
          if let Some(v) = q.t_pop() {
            val_li.push(v);
            got.fetch_add(1, Ordering::AcqRel);
          } else if got.load(Ordering::Acquire) >= total {
            break;
          } else {
            thread::yield_now();
          }
        }
        val_li
      })
    })
    .collect();
  for h in prod_li {
    h.join().expect("join producer");
  }
  let mut val_li = Vec::with_capacity(total);
  for h in cons_li {
    val_li.extend(h.join().expect("join consumer"));
  }
  assert_eq!(val_li.len(), total, "lost or duplicated messages");
  let (mut sum, mut expect) = (0_u64, 0_u64);
  for v in &val_li {
    sum = sum.wrapping_add(*v);
  }
  for p in 0..prod_cnt {
    for s in 0..per_prod {
      expect = expect.wrapping_add(tag(p, s));
    }
  }
  assert_eq!(sum, expect, "checksum drift");
  let set: Vec<u64> = {
    let mut sorted = val_li;
    sorted.sort_unstable();
    sorted.dedup();
    sorted
  };
  assert_eq!(set.len(), total, "duplicate value");
  assert_eq!(q.len(), 0);
}

#[test]
fn shard_select_spans_lanes() {
  let prod_cnt = if cfg!(miri) { 3 } else { 4 };
  let per_prod = if cfg!(miri) { 2 } else { 300 };
  let q = Arc::new(MpmcShardSeg::new());
  let prod_li = spawn_producers(&q, prod_cnt, per_prod);
  for h in prod_li {
    h.join().expect("join producer");
  }
  let total = prod_cnt * per_prod;
  let mut got = 0usize;
  let mut sum = 0_u64;
  while let Some(tok) = q.t_select() {
    // SAFETY: the token came from `try_select` on this queue and is read once.
    let v = unsafe { q.read_token(tok) };
    sum = sum.wrapping_add(v);
    got += 1;
  }
  assert_eq!(got, total, "select lost messages");
  let mut expect = 0_u64;
  for p in 0..prod_cnt {
    for s in 0..per_prod {
      expect = expect.wrapping_add(tag(p, s));
    }
  }
  assert_eq!(sum, expect);
  assert!(q.t_pop().is_none());
}

struct DropSpy {
  cnt: Arc<AtomicUsize>,
}

impl Drop for DropSpy {
  fn drop(&mut self) {
    self.cnt.fetch_add(1, Ordering::AcqRel);
  }
}

#[test]
fn shard_drop_releases_unread_values() {
  let cnt = Arc::new(AtomicUsize::new(0));
  {
    let q = MpmcShardSeg::new();
    for _ in 0..20 {
      assert!(
        q.t_push(DropSpy {
          cnt: Arc::clone(&cnt)
        })
        .is_ok()
      );
    }
    assert_eq!(cnt.load(Ordering::Acquire), 0);
  }
  assert_eq!(cnt.load(Ordering::Acquire), 20);
}

#[test]
fn shard_trim_spare_returns_blocks() {
  let q = MpmcShardSeg::new();
  // Several blocks on one lane leave recycled blocks in that lane's spare pool.
  let total = 5 * 63;
  for i in 0..total {
    assert!(q.t_push(i as u64).is_ok());
  }
  for _ in 0..total {
    assert!(q.t_pop().is_some());
  }
  assert!(q.trim_spare() > 0, "no spare block was recycled");
  assert_eq!(q.len(), 0);
}

/// Runs one 16 producer / 16 consumer reclamation round with a trim janitor.
fn stress_round(per_prod: usize) {
  let prod_cnt = 16usize;
  let cons_cnt = 16usize;
  let q = Arc::new(MpmcShardSeg::new());
  let prod_li = spawn_producers(&q, prod_cnt, per_prod);
  let total = prod_cnt * per_prod;
  let got = Arc::new(AtomicUsize::new(0));
  let done = Arc::new(AtomicUsize::new(0));
  let cons_li: Vec<_> = (0..cons_cnt)
    .map(|_| {
      let q = Arc::clone(&q);
      let got = Arc::clone(&got);
      thread::spawn(move || {
        let mut val_li = Vec::new();
        loop {
          if let Some(v) = q.t_pop() {
            val_li.push(v);
            got.fetch_add(1, Ordering::AcqRel);
          } else if got.load(Ordering::Acquire) >= total {
            break;
          }
        }
        val_li
      })
    })
    .collect();
  let janitor = {
    let q = Arc::clone(&q);
    let done = Arc::clone(&done);
    thread::spawn(move || {
      let mut freed = 0usize;
      while done.load(Ordering::Acquire) == 0 {
        freed += q.trim_spare();
        thread::sleep(Duration::from_millis(1));
      }
      // A short round can finish before the janitor's first 1 ms tick. Reclaim
      // once after the flag flips so the assertion tests reclamation, not the
      // scheduler's decision to run this thread during the round.
      freed += q.trim_spare();
      freed
    })
  };
  for h in prod_li {
    h.join().expect("join producer");
  }
  let mut val_li = Vec::with_capacity(total);
  for h in cons_li {
    val_li.extend(h.join().expect("join consumer"));
  }
  done.store(1, Ordering::Release);
  let freed = janitor.join().expect("join janitor");
  assert_eq!(val_li.len(), total, "lost or duplicated messages");
  let set: Vec<u64> = {
    let mut sorted = val_li;
    sorted.sort_unstable();
    sorted.dedup();
    sorted
  };
  assert_eq!(set.len(), total, "duplicate value");
  assert!(freed > 0, "the janitor freed no block");
  assert_eq!(q.len(), 0);
}

#[test]
#[cfg_attr(miri, ignore = "16 thread stress is too slow under Miri")]
fn shard_16x16_reclaim_short() {
  let per_prod = if cfg!(debug_assertions) { 500 } else { 2_000 };
  stress_round(per_prod);
}

#[test]
#[ignore = "long reclamation sweep of the sharded lanes"]
fn shard_16x16_reclaim_rounds() {
  let round_cnt = env::var("HIO_MPMC_SHARD_ROUND")
    .ok()
    .and_then(|s| s.parse().ok())
    .unwrap_or(4);
  let per_prod = env::var("HIO_MPMC_SHARD_PER_PROD")
    .ok()
    .and_then(|s| s.parse().ok())
    .unwrap_or(if cfg!(debug_assertions) {
      20_000
    } else {
      200_000
    });
  for _ in 0..round_cnt {
    stress_round(per_prod);
  }
}
