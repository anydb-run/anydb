//! Tests for the lap-skipping ticket scheme of `MpmcRing`: exact capacity on
//! non-power-of-two rings, `len` across laps, drop of leftovers and NxM traffic.

#![expect(
  clippy::disallowed_methods,
  reason = "the test drives real producer, consumer and parker threads across cores"
)]
#[path = "support/raw.rs"]
mod raw;

use core::sync::atomic::{AtomicUsize, Ordering};
use std::{
  sync::{Arc, Barrier},
  thread,
};

use hio_queue::{MpmcRing, RawQueue, RawSelectQueue};
use raw::*;

/// Capacities below, at and above their power-of-two slot array.
const CAP_LI: [usize; 13] = [1, 2, 3, 5, 7, 8, 9, 63, 64, 65, 100, 128, 1025];
/// Miri's interpreter is far slower, so it drives only the smallest capacities.
const CAP_LI_MIRI: [usize; 7] = [1, 2, 3, 5, 7, 8, 9];
/// Laps every capacity is driven through on a native run.
const LAP_CNT: usize = 6;
/// Laps every capacity is driven through under Miri.
const LAP_CNT_MIRI: usize = 2;

/// Capacities exercised by this test binary.
#[inline]
fn cap_li() -> &'static [usize] {
  if cfg!(miri) { &CAP_LI_MIRI } else { &CAP_LI }
}

/// Lap count exercised by this test binary.
#[inline]
fn lap_cnt() -> usize {
  if cfg!(miri) { LAP_CNT_MIRI } else { LAP_CNT }
}

#[test]
fn mpmc_ring_keeps_exact_capacity_across_laps() {
  for &cap in cap_li() {
    let q = MpmcRing::new(cap);
    assert_eq!(q.cap(), Some(cap), "cap {cap}");
    assert_eq!(q.len(), 0, "cap {cap} starts empty");

    let mut seq = 0usize;
    for lap in 0..lap_cnt() {
      let mut base = seq;
      // Fill to the exact capacity, then one more must not fit.
      for _ in 0..cap {
        assert!(q.t_push(seq).is_ok(), "cap {cap} lap {lap} push {seq}");
        seq += 1;
      }
      assert!(
        q.t_push(seq).is_err(),
        "cap {cap} lap {lap} exceeded capacity"
      );
      assert_eq!(q.len(), cap, "cap {cap} lap {lap} full len");
      assert!(q.is_full(), "cap {cap} lap {lap} full");

      // Free one slot at a time: each free makes room for exactly one item,
      // so the ring stays one below capacity between the pop and the refill.
      for i in 0..cap {
        assert_eq!(q.t_pop(), Some(base + i), "cap {cap} lap {lap} pop {i}");
        assert_eq!(q.len(), cap - 1, "cap {cap} lap {lap} len after pop {i}");
        if i + 1 < cap {
          assert!(q.t_push(seq).is_ok(), "cap {cap} lap {lap} refill {i}");
          seq += 1;
          assert_eq!(q.len(), cap, "cap {cap} lap {lap} len after refill {i}");
        }
      }
      // Refilled items come out after the fill of this lap.
      while let Some(expect) = q.t_pop() {
        assert_eq!(expect, base + cap, "cap {cap} lap {lap} refilled order");
        base += 1;
      }
      assert_eq!(q.len(), 0, "cap {cap} lap {lap} drained");
      assert!(q.is_empty(), "cap {cap} lap {lap} empty");
    }

    // A half lap followed by interleaved traffic still hands the oldest item out first.
    let round_cnt = if cfg!(miri) { 1 } else { 3 };
    for round in 0..round_cnt {
      let half = cap / 2 + 1;
      for _ in 0..half {
        q.t_push(seq).expect("half push");
        seq += 1;
      }
      assert_eq!(q.len(), half, "cap {cap} round {round} half len");
      let mut oldest = seq - half;
      for _ in 0..half {
        assert_eq!(q.t_pop(), Some(oldest), "cap {cap} round {round} order");
        oldest += 1;
        q.t_push(seq).expect("top up");
        seq += 1;
        assert_eq!(q.len(), half, "cap {cap} round {round} steady len");
      }
      for left in (0..half).rev() {
        assert_eq!(
          q.t_pop(),
          Some(oldest),
          "cap {cap} round {round} drain order"
        );
        oldest += 1;
        assert_eq!(q.len(), left, "cap {cap} round {round} drain len");
      }
    }
  }
}

#[test]
fn mpmc_ring_select_token_releases_slot_on_next_lap() {
  let cap = 100;
  let q = MpmcRing::new(cap);
  for i in 0..cap {
    q.t_push(i).expect("fill");
  }
  // Claim the head without reading it: the ring stays full until the token is consumed.
  let tok = q.t_select().expect("head token");
  assert!(
    q.t_push(cap).is_err(),
    "claimed head still occupies its slot"
  );
  // SAFETY: `tok` is the unconsumed head claim this test just won.
  assert_eq!(unsafe { q.read_token(tok) }, 0);
  assert!(q.t_push(cap).is_ok(), "read token frees exactly one slot");
  assert!(q.t_push(cap + 1).is_err(), "ring is full again");
}

#[derive(Debug)]
struct Tracked {
  cnt: Arc<AtomicUsize>,
}

impl Drop for Tracked {
  fn drop(&mut self) {
    self.cnt.fetch_add(1, Ordering::AcqRel);
  }
}

#[test]
fn mpmc_ring_drops_only_unconsumed_items_of_any_lap() {
  // Two driven laps under Miri still move the cursors past every skipped index.
  let lap_mul = if cfg!(miri) { 2 } else { 3 };
  for &cap in cap_li() {
    for leftover in [0usize, 1, cap / 2, cap] {
      let cnt = Arc::new(AtomicUsize::new(0));
      {
        let q = MpmcRing::new(cap);
        // Drive some laps so head and tail sit past the skipped positions.
        for _ in 0..(cap * lap_mul) {
          q.t_push(Tracked {
            cnt: Arc::clone(&cnt),
          })
          .expect("lap push");
          drop(q.t_pop().expect("lap pop"));
        }
        for _ in 0..leftover {
          q.t_push(Tracked {
            cnt: Arc::clone(&cnt),
          })
          .expect("leftover push");
        }
        assert_eq!(q.len(), leftover, "cap {cap} leftover {leftover}");
      }
      assert_eq!(
        cnt.load(Ordering::Acquire),
        cap * lap_mul + leftover,
        "cap {cap} leftover {leftover} drop count"
      );
    }
  }
}

#[test]
fn mpmc_ring_nxm_sum_on_non_power_of_two_capacity() {
  let side = if cfg!(miri) { 2usize } else { 6usize };
  let per_thread = if cfg!(miri) { 20usize } else { 4_000usize };
  let total_cnt = side * per_thread;
  let expect = (0..total_cnt).map(|v| v + 1).sum::<usize>();

  for cap in [3usize, 100, 128] {
    let q = Arc::new(MpmcRing::new(cap));
    let got = Arc::new(AtomicUsize::new(0));
    let mut tx_li = Vec::with_capacity(side);
    let mut rx_li = Vec::with_capacity(side);
    for p in 0..side {
      let qp = Arc::clone(&q);
      tx_li.push(thread::spawn(move || {
        for i in 0..per_thread {
          let v = p * per_thread + i + 1;
          while qp.t_push(v).is_err() {
            thread::yield_now();
          }
        }
      }));
    }
    for _ in 0..side {
      let (qp, gp) = (Arc::clone(&q), Arc::clone(&got));
      rx_li.push(thread::spawn(move || {
        let mut local_sum = 0usize;
        while gp.fetch_add(1, Ordering::AcqRel) < total_cnt {
          loop {
            match qp.t_pop() {
              Some(v) => {
                local_sum += v;
                break;
              }
              None => thread::yield_now(),
            }
          }
        }
        local_sum
      }));
    }
    for h in tx_li {
      h.join().expect("producer");
    }
    let sum: usize = rx_li.into_iter().map(|h| h.join().expect("consumer")).sum();
    assert_eq!(sum, expect, "cap {cap} sum");
    assert!(q.is_empty(), "cap {cap} drained");
  }
}

#[test]
fn mpmc_ring_try_push_one_never_spurious_full_under_contention() {
  let prod_cnt = if cfg!(miri) { 4usize } else { 8usize };
  let per_prod = if cfg!(miri) { 16usize } else { 2_000usize };
  let total = prod_cnt * per_prod;
  let cap = total + 64;
  let q = Arc::new(MpmcRing::new(cap));
  let start = Arc::new(Barrier::new(prod_cnt));

  let handle_li: Vec<_> = (0..prod_cnt)
    .map(|p| {
      let qp = Arc::clone(&q);
      let start = Arc::clone(&start);
      thread::spawn(move || {
        start.wait();
        for i in 0..per_prod {
          let v = p * per_prod + i;
          assert!(
            qp.t_push_one(v).is_ok(),
            "non-full MpmcRing must not report full on try_push_one"
          );
        }
      })
    })
    .collect();
  for h in handle_li {
    h.join().expect("join mpmc try_push_one prod");
  }
  assert_eq!(q.len(), total);

  // Fill to exact capacity and verify immediate `Err` with zero grace spin.
  for i in total..cap {
    assert!(q.t_push_one(i).is_ok());
  }
  assert!(q.is_full());
  assert_eq!(q.t_push_one(cap), Err(cap));
  // Empty non-blocking pop returns `None` immediately without reading `tail`.
  let empty = MpmcRing::<usize>::new(4);
  assert_eq!(empty.t_pop(), None);
}
