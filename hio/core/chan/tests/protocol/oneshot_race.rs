//! Race coverage for the `Box` kernel lifetime of `oneshot`: send and sender
//! drop racing receive, receiver drop and async cancellation hand the payload
//! out exactly once. Run under AddressSanitizer to catch a freed kernel touch.

#![expect(
  clippy::disallowed_methods,
  reason = "the race suite spawns real sender and receiver threads"
)]
use std::{
  num::NonZeroUsize,
  pin::Pin,
  sync::{
    Arc, Barrier,
    atomic::{AtomicUsize, Ordering},
  },
  task::{Context, Poll, Wake, Waker},
  thread,
  time::{Duration, Instant},
};

use hio_chan::{
  RecvTimeoutErr, TryRecvErr,
  error::SendErr,
  oneshot::{self, OneshotPool, OneshotRx, OneshotTx},
};

/// Rounds per race.
#[cfg(not(miri))]
const ROUND_CNT: usize = 4_000;
#[cfg(miri)]
const ROUND_CNT: usize = 20;
/// Worker threads of the pool storm.
const WORKER_CNT: usize = 4;
/// Messages every pool storm worker pushes.
#[cfg(not(miri))]
const STORM_MSG_CNT: usize = 2_000;
#[cfg(miri)]
const STORM_MSG_CNT: usize = 20;
/// Long enough that a correct wait never runs into it.
const WAIT_MAX: Duration = Duration::from_secs(30);

/// Rounds of the zero-timeout latency probe.
const ZERO_TIMEOUT_ROUND: usize = 1_000;
/// Tolerated median `recv_timeout(Duration::ZERO)` latency.
const ZERO_TIMEOUT_MAX: Duration = Duration::from_micros(5);

struct Spy {
  cnt: Arc<AtomicUsize>,
}

impl Drop for Spy {
  fn drop(&mut self) {
    self.cnt.fetch_add(1, Ordering::AcqRel);
  }
}

fn spy(cnt: &Arc<AtomicUsize>) -> Spy {
  Spy {
    cnt: Arc::clone(cnt),
  }
}

fn race_handle(
  barrier: &Arc<Barrier>,
  dropped: &Arc<AtomicUsize>,
) -> (Arc<Barrier>, Arc<AtomicUsize>) {
  (Arc::clone(barrier), Arc::clone(dropped))
}

/// An already expired deadline returns before the backoff ladder, so a zero
/// timeout is not delayed by the spin and yield budget.
#[cfg_attr(
  miri,
  ignore = "wall-clock latency probe is meaningless under interpreted Miri"
)]
#[test]
fn recv_timeout_zero_deadline_skips_backoff() {
  let (tx, mut rx) = oneshot::channel::<usize>();
  let mut sample_li = Vec::with_capacity(ZERO_TIMEOUT_ROUND);
  for _ in 0..ZERO_TIMEOUT_ROUND {
    let start = Instant::now();
    assert!(matches!(
      rx.recv_timeout(Duration::ZERO),
      Err(RecvTimeoutErr::Timeout)
    ));
    sample_li.push(start.elapsed());
  }
  drop(tx);
  // The median ignores an occasional scheduler preemption, while the old path
  // paid the whole spin/yield ladder on every call.
  sample_li.sort_unstable();
  let median = sample_li[ZERO_TIMEOUT_ROUND / 2];
  assert!(
    median < ZERO_TIMEOUT_MAX,
    "zero timeout paid the backoff budget: {median:?}"
  );
}

/// Races a blocking `send` against every receive flavor of the same channel.
#[test]
fn oneshot_send_races_blocking_receive_flavors() {
  let dropped = Arc::new(AtomicUsize::new(0));
  for round in 0..ROUND_CNT {
    let (tx, mut rx) = oneshot::channel();
    let barrier = Arc::new(Barrier::new(2));
    let (b, d) = race_handle(&barrier, &dropped);
    let sender = thread::spawn(move || {
      b.wait();
      tx.send(spy(&d)).expect("send");
    });
    barrier.wait();
    let got = match round % 3 {
      0 => rx.recv_timeout(WAIT_MAX).expect("recv"),
      1 => loop {
        match rx.recv_timeout(Duration::from_micros(500)) {
          Ok(v) => break v,
          Err(RecvTimeoutErr::Timeout) => continue,
          Err(e) => panic!("oneshot recv_timeout failed: {e:?}"),
        }
      },
      _ => loop {
        match rx.try_recv() {
          Ok(v) => break v,
          Err(TryRecvErr::Empty) => thread::yield_now(),
          Err(TryRecvErr::Closed) => panic!("oneshot closed with a live sender"),
        }
      },
    };
    drop(got);
    sender.join().expect("sender");
    // The kernel is gone: later probes stay closed consistently.
    assert_eq!(rx.try_recv().err(), Some(TryRecvErr::Closed));
    assert_eq!(dropped.load(Ordering::Acquire), round + 1);
  }
}

/// A receiver dropped under a racing `send` either takes the value or hands it back once.
#[test]
fn oneshot_send_races_receiver_drop() {
  let dropped = Arc::new(AtomicUsize::new(0));
  for round in 0..ROUND_CNT {
    let (tx, rx) = oneshot::channel();
    let barrier = Arc::new(Barrier::new(2));
    let (b, d) = race_handle(&barrier, &dropped);
    let sender = thread::spawn(move || {
      b.wait();
      match tx.send(spy(&d)) {
        Ok(()) => {}
        Err(SendErr(v)) => drop(v),
      }
    });
    barrier.wait();
    drop(rx);
    sender.join().expect("sender");
    assert_eq!(dropped.load(Ordering::Acquire), round + 1);
  }
}

/// A dropped sender closes every receive flavor, and `is_closed` follows the receiver drop.
#[test]
fn oneshot_sender_drop_races_receive_flavors() {
  for round in 0..ROUND_CNT {
    let (tx, mut rx) = oneshot::channel::<usize>();
    let barrier = Arc::new(Barrier::new(2));
    let b = Arc::clone(&barrier);
    let closer = thread::spawn(move || {
      b.wait();
      drop(tx);
    });
    barrier.wait();
    let closed = match round % 3 {
      0 => rx.recv_timeout(WAIT_MAX).is_err(),
      1 => loop {
        match rx.recv_timeout(Duration::from_micros(500)) {
          Ok(_) => panic!("oneshot delivered a value without a sender"),
          Err(RecvTimeoutErr::Timeout) => continue,
          Err(RecvTimeoutErr::Closed) => break true,
        }
      },
      _ => loop {
        match rx.try_recv() {
          Ok(_) => panic!("oneshot delivered a value without a sender"),
          Err(TryRecvErr::Empty) => thread::yield_now(),
          Err(TryRecvErr::Closed) => break true,
        }
      },
    };
    assert!(closed, "oneshot stayed open after the sender dropped");
    closer.join().expect("closer");
    assert_eq!(rx.try_recv().err(), Some(TryRecvErr::Closed));

    let (tx, rx) = oneshot::channel::<usize>();
    assert!(!tx.is_closed());
    drop(rx);
    assert!(tx.is_closed());
  }
}

struct CountWake(AtomicUsize);

impl Wake for CountWake {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::AcqRel);
  }
}

/// A pending async receive either wakes to the value or cancels under a racing `send`.
#[test]
fn oneshot_send_races_async_cancel_and_wake() {
  let dropped = Arc::new(AtomicUsize::new(0));
  for round in 0..ROUND_CNT {
    let (tx, mut rx) = oneshot::channel();
    let barrier = Arc::new(Barrier::new(2));
    let (b, d) = race_handle(&barrier, &dropped);
    let sender = thread::spawn(move || {
      b.wait();
      match tx.send(spy(&d)) {
        Ok(()) => {}
        Err(SendErr(v)) => drop(v),
      }
    });
    barrier.wait();
    let woken = Arc::new(CountWake(AtomicUsize::new(0)));
    let waker = Waker::from(Arc::clone(&woken));
    let mut cx = Context::from_waker(&waker);
    let mut poll = |rx: &mut OneshotRx<Spy>| Pin::new(rx).poll(&mut cx);
    match poll(&mut rx) {
      Poll::Ready(Ok(v)) => drop(v),
      Poll::Ready(Err(e)) => panic!("oneshot async recv failed: {e:?}"),
      Poll::Pending if round % 2 == 0 => drop(rx),
      Poll::Pending => {
        while woken.0.load(Ordering::Acquire) == 0 {
          thread::yield_now();
        }
        match poll(&mut rx) {
          Poll::Ready(Ok(v)) => drop(v),
          Poll::Ready(Err(e)) => panic!("oneshot woken recv failed: {e:?}"),
          Poll::Pending => panic!("oneshot woken recv stayed pending"),
        }
      }
    }
    sender.join().expect("sender");
    assert_eq!(dropped.load(Ordering::Acquire), round + 1);
  }
}

/// `wake` runs on the sender between `OS_TX_EXIT` and `OS_TX_FIN`: holding it
/// there parks the sender inside its wake step on demand.
struct HoldWake {
  fired: Arc<AtomicUsize>,
  go: Arc<AtomicUsize>,
}

impl Wake for HoldWake {
  fn wake(self: Arc<Self>) {
    self.fired.store(1, Ordering::Release);
    while self.go.load(Ordering::Acquire) == 0 {
      thread::yield_now();
    }
  }
}

/// A receiver consuming or dropping while the sender is inside its wake step
/// leaves the kernel to the sender and still drops the payload once.
#[test]
fn oneshot_receiver_exits_inside_the_sender_wake() {
  let dropped = Arc::new(AtomicUsize::new(0));
  for round in 0..64 {
    let (tx, mut rx) = oneshot::channel();
    let fired = Arc::new(AtomicUsize::new(0));
    let go = Arc::new(AtomicUsize::new(0));
    let waker = Waker::from(Arc::new(HoldWake {
      fired: Arc::clone(&fired),
      go: Arc::clone(&go),
    }));
    let mut cx = Context::from_waker(&waker);
    assert!(Pin::new(&mut rx).poll(&mut cx).is_pending());
    let barrier = Arc::new(Barrier::new(2));
    let (b, d) = race_handle(&barrier, &dropped);
    let sender = thread::spawn(move || {
      b.wait();
      tx.send(spy(&d)).expect("send");
    });
    barrier.wait();
    while fired.load(Ordering::Acquire) == 0 {
      thread::yield_now();
    }
    if round % 2 == 0 {
      match Pin::new(&mut rx).poll(&mut cx) {
        Poll::Ready(Ok(v)) => drop(v),
        _ => panic!("oneshot consume inside the sender wake did not complete"),
      }
    } else {
      drop(rx);
    }
    go.store(1, Ordering::Release);
    sender.join().expect("sender");
    assert_eq!(dropped.load(Ordering::Acquire), round + 1);
  }
}

/// Pool kernels reused under every ordering keep delivering distinct payloads.
#[test]
fn oneshot_pool_reuse_under_race_storm() {
  let pool = OneshotPool::<usize>::new(NonZeroUsize::new(WORKER_CNT * 2).unwrap());
  type TxChunkLi = Vec<Vec<(usize, OneshotTx<usize>)>>;
  type RxChunkLi = Vec<Vec<(usize, OneshotRx<usize>)>>;
  let mut tx_chunk_li: TxChunkLi = Vec::with_capacity(WORKER_CNT);
  let mut rx_chunk_li: RxChunkLi = Vec::with_capacity(WORKER_CNT);
  for w in 0..WORKER_CNT {
    let mut tx_part = Vec::with_capacity(STORM_MSG_CNT);
    let mut rx_part = Vec::new();
    for i in 0..STORM_MSG_CNT {
      let idx = w * STORM_MSG_CNT + i;
      let (tx, rx) = pool.channel();
      tx_part.push((idx, tx));
      // Every seventh receiver vanishes before its sender runs.
      if idx % 7 != 3 {
        rx_part.push((idx, rx));
      }
    }
    tx_chunk_li.push(tx_part);
    rx_chunk_li.push(rx_part);
  }

  let mut closer_li = Vec::with_capacity(WORKER_CNT);
  for tx_part in tx_chunk_li {
    closer_li.push(thread::spawn(move || {
      for (idx, tx) in tx_part {
        match tx.send(idx) {
          Ok(()) => {}
          Err(SendErr(back)) => assert_eq!(back, idx, "storm payload"),
        }
      }
    }));
  }
  let mut sum_li = Vec::with_capacity(WORKER_CNT);
  for rx_part in rx_chunk_li {
    sum_li.push(thread::spawn(move || {
      let mut sum = 0usize;
      for (idx, rx) in rx_part {
        assert_eq!(rx.recv().expect("storm recv"), idx, "storm order");
        sum += idx;
      }
      sum
    }));
  }
  for h in closer_li {
    h.join().expect("sender");
  }
  let sum: usize = sum_li
    .into_iter()
    .map(|h| h.join().expect("receiver"))
    .sum();
  assert_eq!(
    sum,
    (0..WORKER_CNT * STORM_MSG_CNT).filter(|i| i % 7 != 3).sum()
  );
}
