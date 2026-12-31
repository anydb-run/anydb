//! Lane-table smoke and first-install race tests for [`MpscShardSeg`] and [`MpmcShardSeg`].

#![cfg(feature = "std")]

use std::{sync::Barrier, thread};

use hio_queue::{MpmcShardSeg, MpscShardSeg, RawQueue, RawSelectQueue};

fn t_push<Q: RawQueue>(q: &Q, item: Q::Item) -> Result<(), Q::Item> {
  // SAFETY: test threads uphold the queue's producer cardinality.
  unsafe { q.try_push(item) }
}

fn t_pop<Q: RawQueue>(q: &Q) -> Option<Q::Item> {
  // SAFETY: test thread is the consumer of this queue.
  unsafe { q.try_pop() }
}

fn t_select<Q: RawSelectQueue>(q: &Q) -> Option<Q::Token> {
  // SAFETY: test thread is the consumer of this queue.
  unsafe { q.try_select() }
}

#[test]
fn mpsc_shard_roundtrip_select_and_install_race() {
  let q = MpscShardSeg::<u64>::new();
  for i in 0..300 {
    assert!(t_push(&q, i).is_ok());
  }
  assert_eq!(q.len(), 300);
  let mut seen = 0;
  while let Some(v) = t_pop(&q) {
    assert!(v < 300);
    seen += 1;
  }
  assert_eq!(seen, 300);
  assert!(t_pop(&q).is_none());

  assert!(t_select(&q).is_none());
  assert!(t_push(&q, 7).is_ok());
  let tok = t_select(&q).expect("one lane is ready");
  // SAFETY: token came from `try_select` on this queue.
  assert_eq!(unsafe { q.read_token(tok) }, 7);
  assert!(t_pop(&q).is_none());

  // 17 threads guarantee at least two producers collide on the same lane
  // during first installation.
  let racer_cnt = if cfg!(miri) { 17 } else { 32 };
  let per = if cfg!(miri) { 2 } else { 4 };
  let q = MpscShardSeg::<u64>::new();
  let barrier = Barrier::new(racer_cnt);
  thread::scope(|scope| {
    for racer in 0..racer_cnt {
      let q = &q;
      let barrier = &barrier;
      scope.spawn(move || {
        barrier.wait();
        for k in 0..per {
          let v = (racer * per + k) as u64;
          while t_push(q, v).is_err() {
            thread::yield_now();
          }
        }
      });
    }
  });
  let total = racer_cnt * per;
  let mut got = 0;
  while let Some(v) = t_pop(&q) {
    assert!(v < total as u64);
    got += 1;
  }
  assert_eq!(got, total, "a push through a foreign shell was lost");
  assert_eq!(q.len(), 0);
  let _ = q.trim_spare();
}

#[test]
fn mpmc_shard_roundtrip_select_and_install_race() {
  let q = MpmcShardSeg::<u64>::new();
  for i in 0..300 {
    assert!(t_push(&q, i).is_ok());
  }
  assert_eq!(q.len(), 300);
  let mut seen = 0;
  while let Some(v) = t_pop(&q) {
    assert!(v < 300);
    seen += 1;
  }
  assert_eq!(seen, 300);
  assert!(t_pop(&q).is_none());

  assert!(t_select(&q).is_none());
  assert!(t_push(&q, 7).is_ok());
  let tok = t_select(&q).expect("one lane is ready");
  // SAFETY: token came from `try_select` on this queue.
  assert_eq!(unsafe { q.read_token(tok) }, 7);
  assert!(t_pop(&q).is_none());

  let racer_cnt = if cfg!(miri) { 17 } else { 32 };
  let per = if cfg!(miri) { 2 } else { 4 };
  let q = MpmcShardSeg::<u64>::new();
  let barrier = Barrier::new(racer_cnt);
  thread::scope(|scope| {
    for racer in 0..racer_cnt {
      let q = &q;
      let barrier = &barrier;
      scope.spawn(move || {
        barrier.wait();
        for k in 0..per {
          let v = (racer * per + k) as u64;
          while t_push(q, v).is_err() {
            thread::yield_now();
          }
        }
      });
    }
  });
  let total = racer_cnt * per;
  let mut got = 0;
  while let Some(v) = t_pop(&q) {
    assert!(v < total as u64);
    got += 1;
  }
  assert_eq!(got, total, "a push through a foreign shell was lost");
  assert_eq!(q.len(), 0);
  let _ = q.trim_spare();
}
