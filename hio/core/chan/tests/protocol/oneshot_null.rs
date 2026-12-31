//! Tests for single-RMW Futex oneshot (8 orderings + Drop spy + pool) and close-broadcast `Null`.

#![expect(
  clippy::disallowed_methods,
  reason = "the tests drive real producer, consumer and parker threads across cores"
)]
use core::{
  future::Future,
  num::NonZeroUsize,
  pin::pin,
  sync::atomic::{AtomicUsize, Ordering},
  time::Duration,
};
use std::{
  sync::Arc,
  task::{Context, Waker},
  thread,
};

use hio_chan::{
  RecvTimeoutErr, TryRecvErr, mpmc, mpsc,
  oneshot::{self, OneshotPool},
};

use crate::support::block_on;

struct DropSpy {
  cnt: Arc<AtomicUsize>,
}

impl Drop for DropSpy {
  fn drop(&mut self) {
    self.cnt.fetch_add(1, Ordering::AcqRel);
  }
}

#[test]
fn oneshot_all_orderings_drop_count_and_pool_reuse() {
  let dropped = Arc::new(AtomicUsize::new(0));

  // 1. Send before recv.
  let (tx, rx) = oneshot::channel();
  tx.send(DropSpy {
    cnt: Arc::clone(&dropped),
  })
  .expect("send 1");
  let v = rx.recv().expect("recv 1");
  drop(v);
  assert_eq!(dropped.load(Ordering::Acquire), 1);

  // 2. Recv blocks before send arrives.
  let (tx2, rx2) = oneshot::channel();
  let d2 = Arc::clone(&dropped);
  let h2 = thread::spawn(move || {
    tx2.send(DropSpy { cnt: d2 }).expect("send 2");
  });
  let v2 = rx2.recv().expect("recv 2");
  drop(v2);
  h2.join().expect("h2");
  assert_eq!(dropped.load(Ordering::Acquire), 2);

  // 3. Tx dropped without sending wakes blocked Rx with Closed.
  let (tx3, rx3) = oneshot::channel::<DropSpy>();
  let h3 = thread::spawn(move || drop(tx3));
  assert!(rx3.recv().is_err());
  h3.join().expect("h3");

  // 4. Rx dropped before send recovers payload on SendErr cleanly.
  let (tx4, rx4) = oneshot::channel();
  drop(rx4);
  assert!(tx4.is_closed());
  let err = tx4
    .send(DropSpy {
      cnt: Arc::clone(&dropped),
    })
    .expect_err("rx dropped");
  drop(err.into_inner());
  assert_eq!(dropped.load(Ordering::Acquire), 3);

  // 5. Send succeeds then Rx drops without receiving -> Inner::drop cleans up payload once.
  let (tx5, rx5) = oneshot::channel();
  tx5
    .send(DropSpy {
      cnt: Arc::clone(&dropped),
    })
    .expect("send 5");
  drop(rx5);
  assert_eq!(dropped.load(Ordering::Acquire), 4);

  // 6. Async recv polled before send completes cleanly.
  let (tx6, rx6) = oneshot::channel();
  let d6 = Arc::clone(&dropped);
  let h6 = thread::spawn(move || {
    tx6.send(DropSpy { cnt: d6 }).expect("send 6");
  });
  let v6 = block_on(rx6).expect("async recv 6");
  drop(v6);
  h6.join().expect("h6");
  assert_eq!(dropped.load(Ordering::Acquire), 5);

  // 7. Timed out `recv_timeout` + async poll cancel then drop cleans up cleanly.
  let (tx7, mut rx7) = oneshot::channel::<DropSpy>();
  assert_eq!(rx7.try_recv().err(), Some(TryRecvErr::Empty));
  assert_eq!(
    rx7.recv_timeout(Duration::from_millis(2)).err(),
    Some(RecvTimeoutErr::Timeout)
  );
  {
    let nw = Waker::noop();
    let mut ncx = Context::from_waker(nw);
    let mut rx7_pin = pin!(&mut rx7);
    assert!(rx7_pin.as_mut().poll(&mut ncx).is_pending());
  }
  drop(rx7);
  let err7 = tx7
    .send(DropSpy {
      cnt: Arc::clone(&dropped),
    })
    .expect_err("rx7 dropped");
  drop(err7.into_inner());
  assert_eq!(dropped.load(Ordering::Acquire), 6);

  // 8. OneshotPool reuse loop across send/recv.
  let pool = OneshotPool::<usize>::new(NonZeroUsize::new(4).unwrap());
  for i in 0..8usize {
    let (ptx, prx) = pool.channel();
    ptx.send(i).expect("pool send");
    assert_eq!(prx.recv().expect("pool recv"), i);
  }

  // 9. Repeating `recv_timeout` after a successful take is a stable terminal
  // state: the value is already consumed, so the receiver reports closed
  // instead of panicking or touching a freed kernel.
  let (tx9, mut rx9) = oneshot::channel();
  tx9.send(9usize).expect("send 9");
  assert_eq!(rx9.recv_timeout(Duration::from_secs(1)).expect("recv 9"), 9);
  assert_eq!(
    rx9.recv_timeout(Duration::from_secs(1)).err(),
    Some(RecvTimeoutErr::Closed)
  );
  // `try_recv` keeps mapping the taken value to `Closed` as well.
  assert_eq!(rx9.try_recv().err(), Some(TryRecvErr::Closed));
}

#[test]
fn null_mpsc_and_mpmc_shutdown_broadcast() {
  let (ch, rx) = mpsc::null_block();
  let ch2 = ch.clone();
  assert_eq!(ch.tx_cnt(), 2);
  let h = thread::spawn(move || {
    drop(ch2);
  });
  drop(ch);
  assert!(
    rx.recv().is_err(),
    "Null yields Closed once all CloseHandles drop"
  );
  h.join().expect("h");

  // Multi-receiver MPMC async broadcast shutdown.
  let (bch, brx1) = mpmc::null_async();
  let brx2 = brx1.clone();
  let t1 = thread::spawn(move || block_on(brx1.recv()).is_err());
  let t2 = thread::spawn(move || block_on(brx2.recv()).is_err());
  drop(bch);
  assert!(t1.join().expect("t1"));
  assert!(t2.join().expect("t2"));
}

#[test]
fn null_async_close_vs_park_race_never_misses_wake() {
  for _ in 0..64 {
    let (ch, rx) = mpmc::null_async();
    let t = thread::spawn(move || {
      thread::yield_now();
      drop(ch);
    });
    assert!(block_on(rx.recv()).is_err());
    t.join().expect("mpmc null close join");

    let (sch, mut srx) = mpsc::null_async();
    let st = thread::spawn(move || {
      thread::yield_now();
      drop(sch);
    });
    assert!(block_on(srx.recv()).is_err());
    st.join().expect("mpsc null close join");
  }
}
