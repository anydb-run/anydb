//! Tests for unbounded segmented queues `SpscSeg`, `MpscSeg`, and `MpmcSeg`.

#![expect(
  clippy::disallowed_methods,
  reason = "the test drives real producer, consumer and parker threads across cores"
)]
#[path = "support/raw.rs"]
mod raw;

use core::sync::atomic::{AtomicUsize, Ordering};
use std::{sync::Arc, thread};

use hio_queue::{MpmcSeg, MpscSeg, RawQueue, SpscSeg};
use raw::*;

struct SegDropSpy {
  cnt: Arc<AtomicUsize>,
}

impl Drop for SegDropSpy {
  fn drop(&mut self) {
    self.cnt.fetch_add(1, Ordering::AcqRel);
  }
}

#[test]
fn seg_spsc_cross_block_and_trim_spare() {
  let total = if cfg!(miri) { 300usize } else { 4_000usize };
  let q = Arc::new(SpscSeg::new());
  let qp = Arc::clone(&q);
  let prod = thread::spawn(move || {
    for i in 0..total {
      // SAFETY: this thread is the sole producer.
      unsafe { qp.push(i) };
    }
  });
  for expect in 0..total {
    loop {
      if let Some(v) = q.t_pop() {
        assert_eq!(v, expect);
        break;
      }
      thread::yield_now();
    }
  }
  prod.join().expect("join seg_spsc");
  assert!(q.trim_spare() <= 1);
  assert_eq!(q.trim_spare(), 0);
}

#[test]
fn seg_mpsc_and_mpmc_concurrent_cross_block_and_drop() {
  let prod_cnt = if cfg!(miri) { 3usize } else { 6usize };
  let per_prod = if cfg!(miri) { 70usize } else { 1_500usize };

  let mpsc = Arc::new(MpscSeg::new());
  assert_eq!(mpsc.len(), 0);
  let p_li: Vec<_> = (0..prod_cnt)
    .map(|p| {
      let qp = Arc::clone(&mpsc);
      thread::spawn(move || {
        let mut s = 0usize;
        for i in 0..per_prod {
          let v = p * 100_000 + i + 1;
          qp.push(v);
          s += v;
        }
        s
      })
    })
    .collect();

  let mut got = 0usize;
  let mut sum = 0usize;
  while got < prod_cnt * per_prod {
    if let Some(v) = mpsc.t_pop() {
      sum += v;
      got += 1;
    } else {
      thread::yield_now();
    }
  }
  let expect_mpsc: usize = p_li.into_iter().map(|h| h.join().expect("p")).sum();
  assert_eq!(sum, expect_mpsc);
  assert!(mpsc.trim_spare() <= 8);

  // MpmcSeg concurrent producers & consumers across >1 block boundary.
  let cons_cnt = if cfg!(miri) { 2usize } else { 4usize };
  let mpmc = Arc::new(MpmcSeg::new());
  let rem = Arc::new(AtomicUsize::new(prod_cnt * per_prod));
  let rx_sum = Arc::new(AtomicUsize::new(0));

  let p_h_li: Vec<_> = (0..prod_cnt)
    .map(|p| {
      let qp = Arc::clone(&mpmc);
      thread::spawn(move || {
        let mut s = 0usize;
        for i in 0..per_prod {
          let v = p * 50_000 + i + 1;
          qp.push(v);
          s += v;
        }
        s
      })
    })
    .collect();

  let c_h_li: Vec<_> = (0..cons_cnt)
    .map(|_| {
      let qc = Arc::clone(&mpmc);
      let r = Arc::clone(&rem);
      let s = Arc::clone(&rx_sum);
      thread::spawn(move || {
        let mut local = 0usize;
        loop {
          if let Some(v) = qc.t_pop() {
            local += v;
            r.fetch_sub(1, Ordering::AcqRel);
          } else if r.load(Ordering::Acquire) == 0 {
            break;
          } else {
            thread::yield_now();
          }
        }
        s.fetch_add(local, Ordering::AcqRel);
      })
    })
    .collect();

  let expect_mpmc: usize = p_h_li.into_iter().map(|h| h.join().expect("p")).sum();
  for ch in c_h_li {
    ch.join().expect("c");
  }
  assert_eq!(rx_sum.load(Ordering::Acquire), expect_mpmc);
  assert!(mpmc.trim_spare() <= 4);

  // Drop cleanup across multi-block residual elements.
  let dropped = Arc::new(AtomicUsize::new(0));
  let drop_n = if cfg!(miri) { 80usize } else { 200usize };
  {
    let q1 = MpscSeg::new();
    let q2 = MpmcSeg::new();
    for _ in 0..drop_n {
      q1.push(SegDropSpy {
        cnt: Arc::clone(&dropped),
      });
      q2.push(SegDropSpy {
        cnt: Arc::clone(&dropped),
      });
    }
    drop(q1.t_pop().expect("pop 1"));
    drop(q2.t_pop().expect("pop 2"));
  }
  assert_eq!(dropped.load(Ordering::Acquire), drop_n * 2);
}

/// A preempted `INSTALL_FROM` producer only stalls boundary crossers: the elected
/// producer performs the install, so peers never link a block the consumer may
/// already have recycled. Multi-producer traffic crosses many block boundaries
/// while the consumer stalls, keeping the install chain several blocks deep.
#[test]
fn seg_mpsc_cross_block_install_waits_for_elected_producer() {
  let prod_cnt = if cfg!(miri) { 2usize } else { 8usize };
  let per_prod = if cfg!(miri) { 600usize } else { 30_000usize };
  let q = Arc::new(MpscSeg::new());
  let p_li: Vec<_> = (0..prod_cnt)
    .map(|p| {
      let qp = Arc::clone(&q);
      thread::spawn(move || {
        let mut sum = 0u64;
        for i in 0..per_prod {
          let v = (p as u64) * 1_000_000 + i as u64;
          qp.push(v);
          sum += v;
          // Repeated preemption points around block boundaries (every block
          // has 128 slots, `INSTALL_FROM` is slot 111).
          if i % 13 == 0 {
            thread::yield_now();
          }
        }
        sum
      })
    })
    .collect();

  // Let the producers run far ahead of the consumer, so the linked chain spans
  // many blocks and boundary crossers queue up behind a descheduled installer.
  while q.len() < 512 && !p_li.iter().all(|h| h.is_finished()) {
    thread::yield_now();
  }
  let total = prod_cnt * per_prod;
  let mut got = 0usize;
  let mut sum = 0u64;
  while got < total {
    if let Some(v) = q.t_pop() {
      sum += v;
      got += 1;
    } else {
      thread::yield_now();
    }
  }
  let expect: u64 = p_li.into_iter().map(|h| h.join().expect("p")).sum();
  assert_eq!(got, total);
  assert_eq!(sum, expect);
}

/// A consumer that keeps up with the producers recycles every drained block
/// right at the boundary, so blocks below a crosser's target are already back in
/// the spare pool. Boundary crossers must still wait for the elected installer
/// instead of probing a recycled block.
#[test]
fn seg_mpsc_cross_block_with_recycled_blocks() {
  let prod_cnt = if cfg!(miri) { 2usize } else { 4usize };
  let per_prod = if cfg!(miri) { 900usize } else { 20_000usize };
  let q = Arc::new(MpscSeg::new());
  let p_li: Vec<_> = (0..prod_cnt)
    .map(|p| {
      let qp = Arc::clone(&q);
      thread::spawn(move || {
        let mut sum = 0u64;
        for i in 0..per_prod {
          let v = (p as u64) * 1_000_000 + i as u64;
          qp.push(v);
          sum += v;
          if i % 7 == 0 {
            thread::yield_now();
          }
        }
        sum
      })
    })
    .collect();

  // Drain eagerly: the queue hovers near empty, so the single consumer frees
  // each block at the boundary while producers are crossing it.
  let total = prod_cnt * per_prod;
  let mut got = 0usize;
  let mut sum = 0u64;
  while got < total {
    if let Some(v) = q.t_pop() {
      sum += v;
      got += 1;
    } else {
      thread::yield_now();
    }
  }
  let expect: u64 = p_li.into_iter().map(|h| h.join().expect("p")).sum();
  assert_eq!(got, total);
  assert_eq!(sum, expect);
}

/// `len` must stay exact across the 63-live-slot block boundary, including the
/// boundary ticket the producer of the last live slot consumes during the
/// successor install.
#[test]
fn seg_mpmc_len_exact_across_block_boundaries() {
  let total = if cfg!(miri) { 130usize } else { 63 * 40 + 7 };
  let q = MpmcSeg::new();
  for i in 0..total {
    q.push(i);
    assert_eq!(q.len(), i + 1, "len after push {i}");
    assert!(!q.is_empty());
  }
  for i in 0..total {
    assert_eq!(q.len(), total - i, "len before pop {i}");
    assert_eq!(q.t_pop(), Some(i));
    assert_eq!(q.len(), total - i - 1, "len after pop {i}");
  }
  assert!(q.is_empty());
  assert_eq!(q.t_pop(), None);
  // Reuse must resume at the next block base, not the consumed boundary.
  q.push(total);
  assert_eq!(q.len(), 1);
  assert_eq!(q.t_pop(), Some(total));
  assert_eq!(q.len(), 0);
}

/// Regression: a producer that claims a ticket and is then descheduled while
/// peers push many blocks ahead must still find its block. Consumers therefore
/// never claim past an unpublished slot, or the blocks above the slow producer
/// would be recycled and its block lookup would cross a freed block.
#[test]
fn seg_mpmc_slow_producer_looks_up_block_after_peers_recycle() {
  let prod = if cfg!(miri) { 2usize } else { 8usize };
  let cons = if cfg!(miri) { 2usize } else { 8usize };
  let per = if cfg!(miri) { 20usize } else { 400usize };
  let rounds = if cfg!(miri) { 1usize } else { 8usize };
  let total = prod * per;
  for round in 0..rounds {
    let q = Arc::new(MpmcSeg::new());
    let seen: Arc<Vec<AtomicUsize>> = Arc::new((0..total).map(|_| AtomicUsize::new(0)).collect());
    let rem = Arc::new(AtomicUsize::new(total));
    let p_li: Vec<_> = (0..prod)
      .map(|w| {
        let q = Arc::clone(&q);
        thread::spawn(move || {
          for i in 0..per {
            q.push(w * per + i);
            // Deschedule around block boundaries so peers run far ahead.
            if i % 17 == 0 {
              thread::yield_now();
            }
          }
        })
      })
      .collect();
    let c_li: Vec<_> = (0..cons)
      .map(|_| {
        let q = Arc::clone(&q);
        let seen = Arc::clone(&seen);
        let rem = Arc::clone(&rem);
        thread::spawn(move || {
          loop {
            if let Some(v) = q.t_pop() {
              assert_eq!(
                seen[v].fetch_add(1, Ordering::AcqRel),
                0,
                "round {round} duplicated {v}"
              );
              rem.fetch_sub(1, Ordering::AcqRel);
            } else if rem.load(Ordering::Acquire) == 0 {
              break;
            } else {
              thread::yield_now();
            }
          }
        })
      })
      .collect();
    for h in p_li {
      h.join().expect("producer");
    }
    for h in c_li {
      h.join().expect("consumer");
    }
    for (v, s) in seen.iter().enumerate() {
      assert_eq!(s.load(Ordering::Acquire), 1, "round {round} lost {v}");
    }
    assert!(q.is_empty(), "round {round} len drift: {}", q.len());
    let _ = q.trim_spare();
  }
}

/// Freshly allocated blocks must start with every slot empty, so a push into a
/// block that never saw an explicit per-slot write is visible to the consumer.
#[test]
fn fresh_segmented_blocks_start_empty() {
  const TOTAL: usize = 300;
  let mpsc = MpscSeg::new();
  for item in 0..TOTAL {
    mpsc.push(item);
  }
  for expect in 0..TOTAL {
    assert_eq!(mpsc.t_pop(), Some(expect));
  }
  assert_eq!(mpsc.t_pop(), None);

  let mpmc = MpmcSeg::new();
  for item in 0..TOTAL {
    mpmc.push(item);
  }
  for expect in 0..TOTAL {
    assert_eq!(mpmc.t_pop(), Some(expect));
  }
  assert_eq!(mpmc.t_pop(), None);
}

#[test]
fn drop_burst_segmented_queues_does_not_require_implicit_trim_and_explicit_trim_works() {
  for round in 0..64 {
    let spsc = SpscSeg::new();
    let mpsc = MpscSeg::new();
    let mpmc = MpmcSeg::new();
    for val in 0..1_024_usize {
      // SAFETY: this single-threaded loop is the sole producer.
      unsafe { spsc.push(round ^ val) };
      mpsc.push(round ^ val);
      mpmc.push(round ^ val);
    }
    assert_eq!(spsc.t_pop(), Some(round));
    assert_eq!(mpsc.t_pop(), Some(round));
    assert_eq!(mpmc.t_pop(), Some(round));
    drop((spsc, mpsc, mpmc));
  }
  let _ = hio_queue::trim_process_heap();
}
