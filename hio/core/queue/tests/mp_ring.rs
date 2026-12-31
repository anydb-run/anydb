//! Tests for `MpscRing` and `MpmcRing` under contention.

#![expect(
  clippy::disallowed_methods,
  reason = "the test drives real producer, consumer and parker threads across cores"
)]
#[path = "support/raw.rs"]
mod raw;

use core::sync::atomic::{AtomicUsize, Ordering};
use std::{sync::Arc, thread};

use hio_queue::{MpmcRing, MpscRing, RawQueue, RawSelectQueue};
use raw::*;

struct Tracked {
  cnt: Arc<AtomicUsize>,
}

impl Drop for Tracked {
  fn drop(&mut self) {
    self.cnt.fetch_add(1, Ordering::AcqRel);
  }
}

#[test]
fn mpsc_ring_16x1_sum_batch_and_partial_drop() {
  let prod_cnt = if cfg!(miri) { 4usize } else { 16usize };
  let per_prod = if cfg!(miri) { 25usize } else { 2_000usize };
  let q = Arc::new(MpscRing::new(100));

  let mut handle_li = Vec::with_capacity(prod_cnt);
  for p in 0..prod_cnt {
    let qp = Arc::clone(&q);
    handle_li.push(thread::spawn(move || {
      let mut local_sum = 0usize;
      for i in 0..per_prod {
        let v = p * 100_000 + i + 1;
        while qp.t_push(v).is_err() {
          thread::yield_now();
        }
        local_sum += v;
      }
      local_sum
    }));
  }

  let total_cnt = prod_cnt * per_prod;
  let mut rx_cnt = 0usize;
  let mut rx_sum = 0usize;
  let mut batch = Vec::with_capacity(16);
  while rx_cnt < total_cnt {
    batch.clear();
    // SAFETY: this thread is the sole consumer of the ring.
    let got = unsafe { q.pop_batch(&mut batch, 16) };
    if got == 0 {
      thread::yield_now();
      continue;
    }
    for v in &batch {
      rx_sum += *v;
      rx_cnt += 1;
    }
  }

  let expected_sum: usize = handle_li
    .into_iter()
    .map(|h| h.join().expect("join mpsc prod"))
    .sum();
  assert_eq!(rx_sum, expected_sum);

  // Drop cleanup with residual unconsumed items.
  let dropped = Arc::new(AtomicUsize::new(0));
  {
    let qd = MpscRing::new(5);
    for _ in 0..5 {
      assert!(
        qd.t_push(Tracked {
          cnt: Arc::clone(&dropped)
        })
        .is_ok()
      );
    }
    drop(qd.t_pop().expect("pop 1"));
    assert_eq!(dropped.load(Ordering::Acquire), 1);
  }
  assert_eq!(dropped.load(Ordering::Acquire), 5);
}

/// Capacities below, at and above their power-of-two slot array.
const CAP_LI: [usize; 11] = [1, 2, 3, 5, 8, 9, 63, 64, 65, 100, 1025];
/// Miri drives the small capacities only; `1025` would dominate its runtime.
const CAP_LI_MIRI: [usize; 7] = [1, 2, 3, 5, 8, 9, 63];

#[test]
fn mpsc_ring_keeps_exact_capacity_across_laps_through_every_pop_flavor() {
  let mut batch = Vec::new();
  let cap_li: &[usize] = if cfg!(miri) { &CAP_LI_MIRI } else { &CAP_LI };
  let lap_cnt = if cfg!(miri) { 2usize } else { 6usize };
  for &cap in cap_li {
    let q = MpscRing::new(cap);
    assert_eq!(q.cap(), Some(cap), "cap {cap}");
    let mut seq = 0usize;
    for lap in 0..lap_cnt {
      for _ in 0..cap {
        assert!(q.t_push(seq).is_ok(), "cap {cap} lap {lap} push {seq}");
        seq += 1;
      }
      assert!(
        q.t_push(seq).is_err(),
        "cap {cap} lap {lap} exceeded capacity"
      );
      assert_eq!(q.len(), cap, "cap {cap} lap {lap} full len");

      // Batch, single pop and the selector's claim + read drain in turn.
      let mut oldest = seq - cap;
      let mut left = cap;
      let mut round = lap;
      while left > 0 {
        match round % 3 {
          0 => {
            batch.clear();
            let want = left.min(cap / 2 + 1);
            // SAFETY: this loop is the sole consumer of the ring.
            let got = unsafe { q.pop_batch(&mut batch, want) };
            assert_eq!(got, want, "cap {cap} lap {lap} batch size");
            for v in batch.drain(..) {
              assert_eq!(v, oldest, "cap {cap} lap {lap} batch order");
              oldest += 1;
            }
            left -= got;
          }
          1 => {
            assert_eq!(q.t_pop(), Some(oldest), "cap {cap} lap {lap} pop order");
            oldest += 1;
            left -= 1;
          }
          _ => {
            let tok = q.t_select().expect("head claim");
            // SAFETY: `tok` is the unconsumed head claim this test just won.
            let val = unsafe { q.read_token(tok) };
            assert_eq!(val, oldest, "cap {cap} lap {lap} token order");
            oldest += 1;
            left -= 1;
          }
        }
        round += 1;
        assert_eq!(q.len(), left, "cap {cap} lap {lap} len after pop");
      }
      assert!(q.is_empty(), "cap {cap} lap {lap} drained");
      assert!(q.t_select().is_none(), "cap {cap} lap {lap} empty claim");
    }
  }
}

#[test]
fn mpsc_ring_select_token_frees_its_slot_only_when_read() {
  let cap = 100;
  let q = MpscRing::new(cap);
  for i in 0..cap {
    q.t_push(i).expect("fill");
  }
  // A claim leaves the ring full until the token is consumed.
  let tok = q.t_select().expect("head claim");
  assert!(
    q.t_push(cap).is_err(),
    "claimed head still occupies its slot"
  );
  // SAFETY: `tok` is the unconsumed head claim this test just won.
  assert_eq!(unsafe { q.read_token(tok) }, 0);
  assert!(q.t_push(cap).is_ok(), "read token frees exactly one slot");
  assert!(q.t_push(cap + 1).is_err(), "ring is full again");

  // Consuming the claimed last item leaves the ring empty, so the cached pop
  // path must not hand out a duplicate.
  let empty = MpscRing::new(1);
  empty.t_push(7).expect("push one");
  let tok = empty.t_select().expect("claim the only item");
  // SAFETY: `tok` is the unconsumed claim this test just won.
  assert_eq!(unsafe { empty.read_token(tok) }, 7);
  assert!(empty.t_pop().is_none(), "token read drains the last slot");
}

#[test]
fn mpmc_ring_multi_producer_multi_consumer_sum_and_drop() {
  let prod_cnt = if cfg!(miri) { 3usize } else { 8usize };
  let cons_cnt = if cfg!(miri) { 3usize } else { 8usize };
  let per_prod = if cfg!(miri) { 30usize } else { 2_000usize };
  let q = Arc::new(MpmcRing::new(37));

  let rem = Arc::new(AtomicUsize::new(prod_cnt * per_prod));
  let rx_sum = Arc::new(AtomicUsize::new(0));

  let mut p_handle_li = Vec::with_capacity(prod_cnt);
  for p in 0..prod_cnt {
    let qp = Arc::clone(&q);
    p_handle_li.push(thread::spawn(move || {
      let mut sum = 0usize;
      for i in 0..per_prod {
        let v = p * 50_000 + i + 1;
        while qp.t_push(v).is_err() {
          thread::yield_now();
        }
        sum += v;
      }
      sum
    }));
  }

  let mut c_handle_li = Vec::with_capacity(cons_cnt);
  for _ in 0..cons_cnt {
    let qc = Arc::clone(&q);
    let r = Arc::clone(&rem);
    let s = Arc::clone(&rx_sum);
    c_handle_li.push(thread::spawn(move || {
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
    }));
  }

  let expected_sum: usize = p_handle_li
    .into_iter()
    .map(|h| h.join().expect("join mpmc prod"))
    .sum();
  for ch in c_handle_li {
    ch.join().expect("join mpmc cons");
  }
  assert_eq!(rx_sum.load(Ordering::Acquire), expected_sum);

  // Select token + partial drop test.
  assert!(q.t_push(123).is_ok());
  let tok = q.t_select().expect("select mpmc");
  // SAFETY: `tok` came from `try_select` once.
  assert_eq!(unsafe { q.read_token(tok) }, 123);

  let dropped = Arc::new(AtomicUsize::new(0));
  {
    let qd = MpmcRing::new(3);
    assert!(
      qd.t_push(Tracked {
        cnt: Arc::clone(&dropped)
      })
      .is_ok()
    );
    assert!(
      qd.t_push(Tracked {
        cnt: Arc::clone(&dropped)
      })
      .is_ok()
    );
  }
  assert_eq!(dropped.load(Ordering::Acquire), 2);
}
