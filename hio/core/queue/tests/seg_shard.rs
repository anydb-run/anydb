//! Concurrency and recycling tests for the sharded unbounded MPSC queue.
//!
//! `MpscShardSeg` routes each producer thread to its own `MpscSeg` lane, so the
//! coverage focuses on the routing contract a single `MpscSeg` test cannot
//! express: many producer threads with colliding and distinct lanes, per-thread
//! FIFO, lane activation racing the consumer's `hi` probe, block rollover inside
//! a lane, drained-block reuse, spare trimming, and drop of unread values.

#![expect(
  clippy::disallowed_methods,
  reason = "the test drives real producer and consumer threads across cores"
)]
#[path = "support/raw.rs"]
mod raw;

use core::sync::atomic::{AtomicUsize, Ordering};
use std::{sync::Arc, thread};

use hio_queue::{MpscShardSeg, RawQueue, RawSelectQueue};
use raw::*;

/// Tags a value with its producer index so per-producer FIFO is checkable.
#[inline]
fn tag(prod: usize, seq: usize) -> u64 {
  (prod as u64) * 1_000_000 + seq as u64
}

/// Decodes [`tag`] and asserts the value follows its producer's FIFO.
#[inline]
fn check(seen: &mut [usize], v: u64) {
  let prod = (v / 1_000_000) as usize;
  let seq = (v % 1_000_000) as usize;
  assert_eq!(seq, seen[prod], "producer {prod} out of order");
  seen[prod] += 1;
}

struct DropSpy {
  cnt: Arc<AtomicUsize>,
}

impl Drop for DropSpy {
  fn drop(&mut self) {
    self.cnt.fetch_add(1, Ordering::AcqRel);
  }
}

/// Drains until `expect` values were seen, then joins every producer.
///
/// The consumer never uses `is_finished` as a completion barrier: it is a hint,
/// not a happens-before edge, so a value may still be invisible right after it
/// flips under Miri. Counting to `expect` and joining afterwards is the only
/// sound completion rule.
fn drain_all(
  q: &MpscShardSeg<u64>,
  prod_li: Vec<thread::JoinHandle<()>>,
  seen: &mut [usize],
  expect: usize,
) {
  let mut got = 0usize;
  while got < expect {
    if let Some(v) = q.t_pop() {
      check(seen, v);
      got += 1;
    } else {
      thread::yield_now();
    }
  }
  for h in prod_li {
    h.join().expect("join producer");
  }
  assert!(q.t_pop().is_none());
}

#[test]
fn shard_many_producers_distinct_and_colliding_lanes() {
  // More threads than lanes exercises the masked-lane collision path. Even
  // under Miri use more threads than lanes so the wrap is covered there too.
  let prod_cnt = if cfg!(miri) { 17usize } else { 20usize };
  let per_prod = if cfg!(miri) { 3usize } else { 4_000usize };
  let q = Arc::new(MpscShardSeg::new());
  let prod_li: Vec<_> = (0..prod_cnt)
    .map(|p| {
      let q = Arc::clone(&q);
      thread::spawn(move || {
        for i in 0..per_prod {
          assert!(q.t_push(tag(p, i)).is_ok());
        }
      })
    })
    .collect();

  let total = prod_cnt * per_prod;
  let mut got = 0usize;
  let mut seen = vec![0usize; prod_cnt];
  while got < total {
    if let Some(v) = q.t_pop() {
      check(&mut seen, v);
      got += 1;
    } else {
      thread::yield_now();
    }
  }
  for h in prod_li {
    h.join().expect("join producer");
  }
  assert_eq!(got, total, "lost values across colliding lanes");
  assert!(q.t_pop().is_none());
  assert_eq!(q.len(), 0);
}

#[test]
fn shard_block_rollover_and_drained_reuse() {
  let per_prod = if cfg!(miri) { 300usize } else { 5_000usize };
  let prod_cnt = if cfg!(miri) { 2usize } else { 4usize };
  let q = Arc::new(MpscShardSeg::new());
  let prod_li: Vec<_> = (0..prod_cnt)
    .map(|p| {
      let q = Arc::clone(&q);
      thread::spawn(move || {
        for i in 0..per_prod {
          assert!(q.t_push(tag(p, i)).is_ok());
        }
      })
    })
    .collect();
  let mut seen = vec![0usize; prod_cnt];
  drain_all(&q, prod_li, &mut seen, prod_cnt * per_prod);
  for (p, n) in seen.iter().enumerate() {
    assert_eq!(*n, per_prod, "producer {p} count");
  }
  // Drained lanes park their blocks in the spare pool; a second round reuses them.
  let _ = q.trim_spare();
  for i in 0..600 {
    assert!(q.t_push(i as u64).is_ok());
  }
  for i in 0..600 {
    // A single pushing thread keeps one lane, so the sequence is exact.
    assert_eq!(q.t_pop(), Some(i as u64));
  }
  assert!(q.t_pop().is_none());
  assert!(q.trim_spare() <= 16);
}

#[test]
fn shard_len_sums_every_lane() {
  let q = MpscShardSeg::new();
  assert_eq!(q.len(), 0);
  assert!(q.is_empty());
  // Two threads pin two lanes; the consumer sees the summed length.
  let q = Arc::new(q);
  let q2 = Arc::clone(&q);
  let h = thread::spawn(move || {
    for i in 0..50u64 {
      assert!(q2.t_push(i).is_ok());
    }
  });
  for i in 0..50u64 {
    assert!(q.t_push(1_000 + i).is_ok());
  }
  h.join().expect("join");
  assert_eq!(q.len(), 100);
  let mut n = 0;
  while q.t_pop().is_some() {
    n += 1;
  }
  assert_eq!(n, 100);
  assert_eq!(q.len(), 0);
}

#[test]
fn shard_select_token_reads_the_ready_lane() {
  let q = MpscShardSeg::new();
  assert!(q.t_select().is_none());
  assert!(q.t_push(11u32).is_ok());
  assert!(q.t_push(12u32).is_ok());
  // Same thread, same lane: FIFO.
  let tok = q.t_select().expect("lane ready");
  // SAFETY: token came from `try_select` on this queue.
  assert_eq!(unsafe { q.read_token(tok) }, 11);
  let tok = q.t_select().expect("lane still ready");
  // SAFETY: token came from `try_select` on this queue.
  assert_eq!(unsafe { q.read_token(tok) }, 12);
  assert!(q.t_select().is_none());
}

#[test]
fn shard_drop_releases_unread_values_across_lanes() {
  let dropped = Arc::new(AtomicUsize::new(0));
  let prod_cnt = if cfg!(miri) { 3usize } else { 6usize };
  let per_prod = if cfg!(miri) { 20usize } else { 200usize };
  {
    let q = Arc::new(MpscShardSeg::new());
    let prod_li: Vec<_> = (0..prod_cnt)
      .map(|_| {
        let q = Arc::clone(&q);
        let dropped = Arc::clone(&dropped);
        thread::spawn(move || {
          for _ in 0..per_prod {
            assert!(
              q.t_push(DropSpy {
                cnt: Arc::clone(&dropped),
              })
              .is_ok()
            );
          }
        })
      })
      .collect();
    for h in prod_li {
      h.join().expect("join");
    }
    // Pop 20 so both popped and unpopped paths run when the queue drops.
    for _ in 0..20 {
      drop(q.t_pop().expect("value"));
    }
    assert_eq!(q.len(), prod_cnt * per_prod - 20);
  }
  assert_eq!(dropped.load(Ordering::Acquire), prod_cnt * per_prod);
}

#[test]
fn shard_consumer_started_before_first_push() {
  let q = Arc::new(MpscShardSeg::new());
  let qc = Arc::clone(&q);
  let consumer = thread::spawn(move || {
    let mut seen = Vec::new();
    loop {
      if let Some(v) = qc.t_pop() {
        seen.push(v);
        if seen.len() == 128 {
          return seen;
        }
      } else {
        thread::yield_now();
      }
    }
  });
  let qp = Arc::clone(&q);
  let producer = thread::spawn(move || {
    for i in 0..128u64 {
      assert!(qp.t_push(i).is_ok());
    }
  });
  producer.join().expect("join producer");
  let seen = consumer.join().expect("join consumer");
  assert_eq!(seen, (0..128u64).collect::<Vec<_>>());
}

/// Pins the documented ordering contract.
///
/// Per-thread FIFO is guaranteed and asserted. Nothing stronger is asserted
/// across producers or across a thread move of one handle: the consumer drains
/// one lane at a time, so those messages may be interleaved or reversed. This
/// test would keep passing if the queue became globally FIFO, but it fails if a
/// change ever reorders the sends of a single thread, which is the guarantee
/// callers may rely on.
#[test]
fn shard_ordering_is_per_thread_fifo() {
  let per = if cfg!(miri) { 20usize } else { 2_000usize };

  // Two producers, one handle each: only each producer's own order is asserted.
  let q = Arc::new(MpscShardSeg::new());
  let prod_li: Vec<_> = (0..2)
    .map(|p| {
      let q = Arc::clone(&q);
      thread::spawn(move || {
        for i in 0..per {
          assert!(q.t_push(tag(p, i)).is_ok());
        }
      })
    })
    .collect();
  for h in prod_li {
    h.join().expect("join producer");
  }
  let mut seen = [0usize; 2];
  let mut got = 0usize;
  while let Some(v) = q.t_pop() {
    // `check` asserts this producer's sequence is strictly increasing.
    check(&mut seen, v);
    got += 1;
  }
  assert_eq!(got, 2 * per);
  assert_eq!(seen, [per, per]);

  // One handle moved across two threads: each segment stays FIFO, but the two
  // segments may be received in either order. Tagging each segment with its own
  // producer index lets `check` assert per-segment order without pinning the
  // cross-segment order the contract deliberately leaves undefined.
  let q = Arc::new(MpscShardSeg::new());
  let q2 = Arc::clone(&q);
  thread::spawn(move || {
    for i in 0..per {
      assert!(q2.t_push(tag(0, i)).is_ok());
    }
  })
  .join()
  .expect("first thread");
  for i in 0..per {
    assert!(q.t_push(tag(1, i)).is_ok());
  }
  let mut seg = [0usize; 2];
  let mut got = 0usize;
  while let Some(v) = q.t_pop() {
    check(&mut seg, v);
    got += 1;
  }
  assert_eq!(got, 2 * per);
  assert_eq!(seg, [per, per]);
}
