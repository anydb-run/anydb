//! Regression tests for `MpscRing` slot stamps around the wrap ticket.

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

use hio_queue::{MpscRing, RawQueue};
use raw::*;

/// Capacities whose lap is wider than the live span, so the tickets around
/// `cap - 3` exercise the unused-tail skip and the stamp checks next to it.
const WRAP_CAP_LI: [usize; 2] = [32, 100];

#[derive(Debug)]
struct DropSpy {
  cnt: Arc<AtomicUsize>,
}

impl Drop for DropSpy {
  fn drop(&mut self) {
    self.cnt.fetch_add(1, Ordering::AcqRel);
  }
}

#[test]
fn mpsc_ring_starts_empty_on_every_pop_flavor() {
  for cap in WRAP_CAP_LI {
    let q = MpscRing::<u64>::new(cap);
    assert_eq!(q.cap(), Some(cap));
    assert_eq!(q.len(), 0, "cap {cap}");
    for _ in 0..4 {
      assert!(q.t_pop().is_none(), "cap {cap} empty pop");
      assert!(q.t_pop().is_none(), "cap {cap} empty pop");
    }
    let mut out = Vec::new();
    // SAFETY: this test is the sole consumer of the ring.
    let got = unsafe { q.pop_batch(&mut out, cap) };
    assert_eq!(got, 0, "cap {cap} empty batch");
    assert!(out.is_empty(), "cap {cap} empty batch output");
    assert!(q.t_select().is_none(), "cap {cap} empty select");
  }
}

#[test]
fn mpsc_ring_head_on_the_wrap_ticket_stays_empty() {
  for cap in WRAP_CAP_LI {
    let dropped = Arc::new(AtomicUsize::new(0));
    let q = MpscRing::new(cap);
    for _ in 0..cap - 3 {
      q.t_push(DropSpy {
        cnt: Arc::clone(&dropped),
      })
      .expect("fill up to the wrap ticket");
    }
    for _ in 0..cap - 3 {
      drop(q.t_pop().expect("committed pop"));
    }
    assert_eq!(
      dropped.load(Ordering::Acquire),
      cap - 3,
      "cap {cap} consumed items drop once"
    );
    assert!(q.is_empty(), "cap {cap} drained to the wrap ticket");
    // The consumer now owns ticket `cap - 3`; nothing is published there yet.
    assert!(q.t_pop().is_none(), "cap {cap} no premature pop");
    assert!(q.t_pop().is_none(), "cap {cap} no premature pop");
    assert!(q.t_select().is_none(), "cap {cap} no premature claim");
    assert_eq!(
      dropped.load(Ordering::Acquire),
      cap - 3,
      "cap {cap} spurious reads must not drop"
    );
    drop(q);
    assert_eq!(
      dropped.load(Ordering::Acquire),
      cap - 3,
      "cap {cap} empty ring drops nothing"
    );
  }
}

#[test]
fn mpsc_ring_drops_each_item_once_at_and_across_the_wrap_ticket() {
  for cap in WRAP_CAP_LI {
    let dropped = Arc::new(AtomicUsize::new(0));

    // At the wrap ticket: every filled slot was committed, so each value drops
    // exactly once and no unpublished slot is treated as live.
    {
      let q = MpscRing::new(cap);
      for _ in 0..cap - 3 {
        q.t_push(DropSpy {
          cnt: Arc::clone(&dropped),
        })
        .expect("push");
      }
      assert_eq!(q.len(), cap - 3, "cap {cap} filled");
      assert_eq!(
        dropped.load(Ordering::Acquire),
        0,
        "cap {cap} nothing dropped"
      );
      drop(q);
    }
    assert_eq!(
      dropped.load(Ordering::Acquire),
      cap - 3,
      "cap {cap} at-wrap drop count"
    );
    dropped.store(0, Ordering::Release);

    // Across the wrap ticket: consume `cap - 3` of a full ring, leaving the head
    // on the wrap ticket and three values for the queue's own drop.
    {
      let q = MpscRing::new(cap);
      for _ in 0..cap {
        q.t_push(DropSpy {
          cnt: Arc::clone(&dropped),
        })
        .expect("push full");
      }
      let mut out = Vec::new();
      // SAFETY: this test is the sole consumer of the ring.
      let got = unsafe { q.pop_batch(&mut out, cap - 3) };
      assert_eq!(got, cap - 3, "cap {cap} batch");
      assert_eq!(
        dropped.load(Ordering::Acquire),
        0,
        "cap {cap} batch keeps items alive"
      );
      drop(out);
      assert_eq!(
        dropped.load(Ordering::Acquire),
        cap - 3,
        "cap {cap} batch drop count"
      );
      assert_eq!(q.len(), 3, "cap {cap} three left");
      drop(q);
    }
    assert_eq!(
      dropped.load(Ordering::Acquire),
      cap,
      "cap {cap} across-wrap drop count"
    );
  }
}

#[test]
fn mpsc_ring_pops_only_published_tickets_under_contention() {
  let total = if cfg!(miri) { 200usize } else { 50_000usize };
  for cap in WRAP_CAP_LI {
    let q = Arc::new(MpscRing::new(cap));
    let q_prod = Arc::clone(&q);
    let prod = thread::spawn(move || {
      for v in 0..total {
        while q_prod.t_push(v).is_err() {
          thread::yield_now();
        }
      }
    });

    let mut next = 0usize;
    let mut out = Vec::new();
    while next < total {
      out.clear();
      let got = if next % 2 == 0 {
        // SAFETY: this loop is the sole consumer of the ring.
        unsafe { q.pop_batch(&mut out, 4) }
      } else if let Some(v) = q.t_pop() {
        out.push(v);
        1
      } else {
        0
      };
      for v in out.drain(..) {
        assert_eq!(v, next, "cap {cap} fifo order");
        next += 1;
      }
      if got == 0 {
        thread::yield_now();
      }
    }
    prod.join().expect("join mpsc prod");
    assert!(q.is_empty(), "cap {cap} drained");
    assert!(q.t_pop().is_none(), "cap {cap} stays empty");
  }
}

#[test]
fn mpsc_ring_try_push_one_never_spurious_full_under_contention() {
  let prod_cnt = if cfg!(miri) { 4usize } else { 8usize };
  let per_prod = if cfg!(miri) { 16usize } else { 2_000usize };
  let total = prod_cnt * per_prod;
  let cap = total + 64;
  let q = Arc::new(MpscRing::new(cap));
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
            "non-full MpscRing must not report full on try_push_one"
          );
        }
      })
    })
    .collect();
  for h in handle_li {
    h.join().expect("join mpsc try_push_one prod");
  }
  assert_eq!(q.len(), total);

  // Fill to exact capacity and verify immediate `Err` with zero grace spin.
  for i in total..cap {
    assert!(q.t_push_one(i).is_ok());
  }
  assert!(q.is_full());
  assert_eq!(q.t_push_one(cap), Err(cap));
}
