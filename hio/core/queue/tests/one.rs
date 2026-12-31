//! Tests for inline zero-heap capacity-1 queues `OneSpsc`, `OneMpsc`, and `OneMpmc`.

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

use hio_queue::{OneMpmc, OneMpsc, OneSpsc, RawQueue, RawSelectQueue};
use raw::*;

struct DropCount {
  cnt: Arc<AtomicUsize>,
}

impl Drop for DropCount {
  fn drop(&mut self) {
    self.cnt.fetch_add(1, Ordering::AcqRel);
  }
}

#[test]
fn one_spsc_ping_pong_and_drop() {
  let rounds = if cfg!(miri) { 40usize } else { 10_000usize };
  let q = Arc::new(OneSpsc::new());
  assert_eq!(q.cap(), Some(1));
  let qp = Arc::clone(&q);
  let prod = thread::spawn(move || {
    for i in 0..rounds {
      while qp.t_push(i).is_err() {
        thread::yield_now();
      }
    }
  });
  for expect in 0..rounds {
    loop {
      if let Some(v) = q.t_pop() {
        assert_eq!(v, expect);
        break;
      }
      thread::yield_now();
    }
  }
  prod.join().expect("join one_spsc prod");

  assert!(q.t_push(55).is_ok());
  assert_eq!(q.t_push(66), Err(66));
  let tok = q.t_select().expect("select");
  // SAFETY: `tok` returned once by `try_select`.
  assert_eq!(unsafe { q.read_token(tok) }, 55);

  let dropped = Arc::new(AtomicUsize::new(0));
  {
    let qd = OneSpsc::new();
    assert!(
      qd.t_push(DropCount {
        cnt: Arc::clone(&dropped)
      })
      .is_ok()
    );
  }
  assert_eq!(dropped.load(Ordering::Acquire), 1);
}

#[test]
fn one_mpsc_and_one_mpmc_contention_and_drop() {
  let prod_cnt = if cfg!(miri) { 3usize } else { 8usize };
  let per_prod = if cfg!(miri) { 20usize } else { 1_000usize };

  // OneMpsc: Nx1.
  let mpsc = Arc::new(OneMpsc::new());
  let mut p_li = Vec::with_capacity(prod_cnt);
  for p in 0..prod_cnt {
    let qp = Arc::clone(&mpsc);
    p_li.push(thread::spawn(move || {
      let mut sum = 0usize;
      for i in 0..per_prod {
        let v = p * 10_000 + i + 1;
        while qp.t_push(v).is_err() {
          thread::yield_now();
        }
        sum += v;
      }
      sum
    }));
  }
  let mut mpsc_got = 0usize;
  let mut mpsc_sum = 0usize;
  while mpsc_got < prod_cnt * per_prod {
    if let Some(v) = mpsc.t_pop() {
      mpsc_sum += v;
      mpsc_got += 1;
    } else {
      thread::yield_now();
    }
  }
  let mpsc_expect: usize = p_li.into_iter().map(|h| h.join().expect("join")).sum();
  assert_eq!(mpsc_sum, mpsc_expect);

  // OneMpmc: 4x4 (or 2x2 in Miri).
  let n_side = if cfg!(miri) { 2usize } else { 4usize };
  let mpmc = Arc::new(OneMpmc::new());
  let rem = Arc::new(AtomicUsize::new(n_side * per_prod));
  let c_sum = Arc::new(AtomicUsize::new(0));

  let p_h_li: Vec<_> = (0..n_side)
    .map(|p| {
      let qp = Arc::clone(&mpmc);
      thread::spawn(move || {
        let mut s = 0usize;
        for i in 0..per_prod {
          let v = p * 10_000 + i + 1;
          while qp.t_push(v).is_err() {
            thread::yield_now();
          }
          s += v;
        }
        s
      })
    })
    .collect();

  let c_h_li: Vec<_> = (0..n_side)
    .map(|_| {
      let qc = Arc::clone(&mpmc);
      let r = Arc::clone(&rem);
      let cs = Arc::clone(&c_sum);
      thread::spawn(move || {
        let mut s = 0usize;
        loop {
          if let Some(v) = qc.t_pop() {
            s += v;
            r.fetch_sub(1, Ordering::AcqRel);
          } else if r.load(Ordering::Acquire) == 0 {
            break;
          } else {
            thread::yield_now();
          }
        }
        cs.fetch_add(s, Ordering::AcqRel);
      })
    })
    .collect();

  let expect_mpmc: usize = p_h_li.into_iter().map(|h| h.join().expect("p")).sum();
  for ch in c_h_li {
    ch.join().expect("c");
  }
  assert_eq!(c_sum.load(Ordering::Acquire), expect_mpmc);

  // Drop accounting for OneMpsc & OneMpmc holding live unconsumed items.
  let dropped = Arc::new(AtomicUsize::new(0));
  {
    let q1 = OneMpsc::new();
    let q2 = OneMpmc::new();
    assert!(
      q1.t_push(DropCount {
        cnt: Arc::clone(&dropped)
      })
      .is_ok()
    );
    assert!(
      q2.t_push(DropCount {
        cnt: Arc::clone(&dropped)
      })
      .is_ok()
    );
  }
  assert_eq!(dropped.load(Ordering::Acquire), 2);
}

#[test]
fn one_push_after_foreign_push_pop_lap() {
  // Regression for stale `tail` snapshots: an interleaved push+pop lap advances
  // `head` without the probing producer observing it, which must not be reported
  // as a full capacity-1 queue.
  let rounds = if cfg!(miri) { 200usize } else { 50_000usize };

  let mpsc = Arc::new(OneMpsc::new());
  let mp = Arc::clone(&mpsc);
  let helper = thread::spawn(move || {
    for i in 0..rounds {
      while mp.t_push(i).is_err() {
        thread::yield_now();
      }
      while mp.t_pop().is_none() {
        thread::yield_now();
      }
    }
  });
  for i in 0..rounds {
    loop {
      if mpsc.t_push(i).is_ok() {
        break;
      }
      thread::yield_now();
    }
    while mpsc.t_pop().is_none() {
      thread::yield_now();
    }
  }
  helper.join().expect("join mpsc helper");

  let mpmc = Arc::new(OneMpmc::new());
  let mp = Arc::clone(&mpmc);
  let helper = thread::spawn(move || {
    for i in 0..rounds {
      while mp.t_push(i).is_err() {
        thread::yield_now();
      }
      while mp.t_pop().is_none() {
        thread::yield_now();
      }
    }
  });
  for i in 0..rounds {
    loop {
      if mpmc.t_push(i).is_ok() {
        break;
      }
      thread::yield_now();
    }
    while mpmc.t_pop().is_none() {
      thread::yield_now();
    }
  }
  helper.join().expect("join mpmc helper");
}

#[test]
fn one_try_push_one_retries_stale_tail_and_rejects_full_immediately() {
  let prod_cnt = if cfg!(miri) { 3usize } else { 8usize };
  let rounds = if cfg!(miri) { 40usize } else { 4_000usize };

  // OneMpsc: full slot rejects immediately; concurrent producers never lose items.
  let mpsc = Arc::new(OneMpsc::new());
  assert!(mpsc.t_push_one(1usize).is_ok());
  assert_eq!(mpsc.t_push_one(2usize), Err(2usize));
  assert_eq!(mpsc.t_pop(), Some(1usize));

  let start = Arc::new(Barrier::new(prod_cnt));
  let p_li: Vec<_> = (0..prod_cnt)
    .map(|p| {
      let qp = Arc::clone(&mpsc);
      let start = Arc::clone(&start);
      thread::spawn(move || {
        start.wait();
        let mut sum = 0usize;
        for i in 0..rounds {
          let v = p * rounds + i + 1;
          while qp.t_push_one(v).is_err() {
            thread::yield_now();
          }
          sum += v;
        }
        sum
      })
    })
    .collect();
  let mut got = 0usize;
  let mut got_sum = 0usize;
  while got < prod_cnt * rounds {
    if let Some(v) = mpsc.t_pop() {
      got_sum += v;
      got += 1;
    } else {
      thread::yield_now();
    }
  }
  let expect_sum: usize = p_li.into_iter().map(|h| h.join().expect("join")).sum();
  assert_eq!(got_sum, expect_sum);

  // OneMpmc: full slot rejects immediately; concurrent producers never lose items.
  let mpmc = Arc::new(OneMpmc::new());
  assert!(mpmc.t_push_one(1usize).is_ok());
  assert_eq!(mpmc.t_push_one(2usize), Err(2usize));
  assert_eq!(mpmc.t_pop(), Some(1usize));

  let start = Arc::new(Barrier::new(prod_cnt));
  let p_li: Vec<_> = (0..prod_cnt)
    .map(|p| {
      let qp = Arc::clone(&mpmc);
      let start = Arc::clone(&start);
      thread::spawn(move || {
        start.wait();
        let mut sum = 0usize;
        for i in 0..rounds {
          let v = p * rounds + i + 1;
          while qp.t_push_one(v).is_err() {
            thread::yield_now();
          }
          sum += v;
        }
        sum
      })
    })
    .collect();
  let mut got = 0usize;
  let mut got_sum = 0usize;
  while got < prod_cnt * rounds {
    if let Some(v) = mpmc.t_pop() {
      got_sum += v;
      got += 1;
    } else {
      thread::yield_now();
    }
  }
  let expect_sum: usize = p_li.into_iter().map(|h| h.join().expect("join")).sum();
  assert_eq!(got_sum, expect_sum);
}
