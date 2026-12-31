//! Tests for bounded `SpscRing` and lazy-allocated `LazySpscRing`.

#![expect(
  clippy::disallowed_methods,
  reason = "the test drives real producer, consumer and parker threads across cores"
)]
#[path = "support/raw.rs"]
mod raw;

use core::sync::atomic::{AtomicUsize, Ordering};
use std::{
  panic::{AssertUnwindSafe, catch_unwind},
  sync::Arc,
  thread,
};

use hio_queue::{LazySpscRing, RawQueue, RawSelectQueue, SpscRing};
use raw::*;

struct DropSpy {
  cnt: Arc<AtomicUsize>,
}

impl Drop for DropSpy {
  fn drop(&mut self) {
    self.cnt.fetch_add(1, Ordering::AcqRel);
  }
}

#[test]
fn spsc_exact_cap_backpressure_and_drop_count() {
  for cap in [1usize, 3, 100, 128] {
    let q = SpscRing::new(cap);
    assert_eq!(q.cap(), Some(cap));
    for i in 0..cap {
      assert!(q.t_push(i).is_ok(), "push {i} failed for cap={cap}");
    }
    assert_eq!(q.len(), cap);
    assert!(q.is_full());
    assert_eq!(q.t_push(999), Err(999));

    for i in 0..cap {
      assert_eq!(q.t_pop(), Some(i));
    }
    assert!(q.is_empty());
    assert_eq!(q.t_pop(), None);
  }

  // Non-trivial Drop accounting with wrapped indices.
  let dropped = Arc::new(AtomicUsize::new(0));
  {
    let q = SpscRing::new(5);
    for _ in 0..3 {
      q.t_push(DropSpy {
        cnt: Arc::clone(&dropped),
      })
      .ok()
      .expect("push");
      drop(q.t_pop().expect("pop"));
    }
    assert_eq!(dropped.load(Ordering::Acquire), 3);
    for _ in 0..4 {
      q.t_push(DropSpy {
        cnt: Arc::clone(&dropped),
      })
      .ok()
      .expect("push remain");
    }
  }
  assert_eq!(dropped.load(Ordering::Acquire), 7);
}

#[test]
fn spsc_ring_keeps_exact_capacity_across_laps_through_every_flavor() {
  let mut src = Vec::new();
  let mut out = Vec::new();
  // Miri's interpreter skips the large ring and long lap run.
  let cap_li: &[usize] = if cfg!(miri) {
    &[1, 2, 3, 5, 9, 63]
  } else {
    &[1, 2, 3, 5, 9, 63, 64, 65, 100, 1025]
  };
  let lap_cnt = if cfg!(miri) { 2usize } else { 6usize };
  for &cap in cap_li {
    let q = SpscRing::new(cap);
    assert_eq!(q.cap(), Some(cap), "cap {cap}");
    let mut seq = 0usize;
    let mut oldest = 0usize;
    for lap in 0..lap_cnt {
      // Fill with a batch of a third, then singles up to the exact capacity.
      src.clear();
      src.extend(seq..seq + cap / 3);
      let mut filled = q.t_push_batch(&mut src);
      assert_eq!(filled, cap / 3, "cap {cap} lap {lap} batch push");
      while filled < cap {
        assert!(
          q.t_push(seq + filled).is_ok(),
          "cap {cap} lap {lap} push {filled}"
        );
        filled += 1;
      }
      assert!(
        q.t_push(seq + cap).is_err(),
        "cap {cap} lap {lap} exceeded capacity"
      );
      assert_eq!(q.len(), cap, "cap {cap} lap {lap} full len");
      seq += cap;

      // Drain with a batch of half plus one, then singles and selector claims.
      out.clear();
      let want = cap / 2 + 1;
      assert_eq!(
        q.t_pop_batch(&mut out, want),
        want,
        "cap {cap} lap {lap} batch pop"
      );
      for v in out.drain(..) {
        assert_eq!(v, oldest, "cap {cap} lap {lap} batch order");
        oldest += 1;
      }
      for left in 0..cap - want {
        if left % 3 == 0 {
          assert_eq!(q.t_pop(), Some(oldest), "cap {cap} lap {lap} pop order");
        } else {
          let tok = q.t_select().expect("head claim");
          // SAFETY: `tok` is the unconsumed head claim this test just won.
          let val = unsafe { q.read_token(tok) };
          assert_eq!(val, oldest, "cap {cap} lap {lap} token order");
        }
        oldest += 1;
      }
      assert!(q.is_empty(), "cap {cap} lap {lap} drained");
      assert!(q.t_select().is_none(), "cap {cap} lap {lap} empty claim");
    }
  }
}

#[test]
fn spsc_batch_concurrent_and_select_token() {
  let total = if cfg!(miri) { 150usize } else { 20_000usize };
  let q = Arc::new(SpscRing::new(64));
  let q_prod = Arc::clone(&q);

  let prod = thread::spawn(move || {
    let mut next = 0usize;
    let mut batch = Vec::with_capacity(16);
    while next < total {
      batch.clear();
      let end = (next + 16).min(total);
      for v in next..end {
        batch.push(v);
      }
      let pushed = q_prod.t_push_batch(&mut batch);
      next += pushed;
      if pushed == 0 {
        thread::yield_now();
      }
    }
  });

  let mut expect = 0usize;
  let mut rx_buf = Vec::with_capacity(16);
  while expect < total {
    rx_buf.clear();
    let popped = q.t_pop_batch(&mut rx_buf, 16);
    if popped == 0 {
      thread::yield_now();
      continue;
    }
    for v in &rx_buf {
      assert_eq!(*v, expect);
      expect += 1;
    }
  }
  prod.join().expect("join spsc prod");

  // Select two-phase token check.
  assert!(q.t_select().is_none());
  assert!(q.t_push(77).is_ok());
  let tok = q.t_select().expect("select tok");
  // SAFETY: `tok` came from `try_select` on `q` and is read once.
  assert_eq!(unsafe { q.read_token(tok) }, 77);
  assert!(q.is_empty());
}

#[test]
fn lazy_spsc_allocates_only_on_first_write() {
  let lazy = LazySpscRing::<u64>::new(8);
  assert!(!lazy.is_allocated());
  assert!(lazy.is_empty());
  assert_eq!(lazy.t_pop(), None);
  assert!(!lazy.is_allocated());

  assert!(lazy.t_push(10).is_ok());
  assert!(lazy.is_allocated());
  assert_eq!(lazy.len(), 1);
  assert_eq!(lazy.t_pop(), Some(10));
}

#[test]
fn spsc_pop_batch_mapped_panic_never_rereads_slot() {
  let dropped = Arc::new(AtomicUsize::new(0));
  let q = SpscRing::new(8);
  for _ in 0..3 {
    q.t_push(DropSpy {
      cnt: Arc::clone(&dropped),
    })
    .ok()
    .expect("push");
  }

  let mut out_li: Vec<DropSpy> = Vec::new();
  let mut mapped = 0usize;
  let res = catch_unwind(AssertUnwindSafe(|| {
    q.t_pop_batch_mapped(&mut out_li, 3, |val| {
      mapped += 1;
      assert!(mapped < 2, "map panics on the second element");
      val
    });
  }));
  assert!(res.is_err());
  assert_eq!(mapped, 2);
  // The first mapped value reached `out_li`; the second was dropped by `map`.
  assert_eq!(out_li.len(), 1);
  assert_eq!(dropped.load(Ordering::Acquire), 1);

  // The cursor advanced past both consumed slots, so the third one pops once.
  assert!(q.t_pop().is_some());
  assert_eq!(dropped.load(Ordering::Acquire), 2);
  drop(out_li);
  assert_eq!(dropped.load(Ordering::Acquire), 3);
  drop(q);
  assert_eq!(dropped.load(Ordering::Acquire), 3);
}
