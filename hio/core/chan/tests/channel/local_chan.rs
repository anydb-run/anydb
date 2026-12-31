//! Same-thread (`!Send`) channel tests: fence-free protocol, park/wake, close,
//! and high-volume round-trip checksums driven on one thread.

use core::{
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::{
  sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
  },
  task::Wake,
};

use hio_chan::{RecvErr, SendErr, TryRecvErr, TrySendErr, mpsc, spsc};

/// Round-trip count; Miri interprets every instruction, so it runs a shorter loop.
#[cfg(not(miri))]
const ROUND_CNT: u64 = 10_000;
#[cfg(miri)]
const ROUND_CNT: u64 = 64;

/// Waker that only counts wake calls, so a parked future can be observed from
/// the same thread without an executor.
struct CountWake(Arc<AtomicUsize>);

impl Wake for CountWake {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::Relaxed);
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.fetch_add(1, Ordering::Relaxed);
  }
}

/// Test context pair keeping the wake counter alive alongside the `Waker`.
struct Probe {
  cnt: Arc<AtomicUsize>,
  waker: Waker,
}

impl Probe {
  fn new() -> Self {
    let cnt = Arc::new(AtomicUsize::new(0));
    let waker = Waker::from(Arc::new(CountWake(Arc::clone(&cnt))));
    Self { cnt, waker }
  }

  fn cx(&self) -> Context<'_> {
    Context::from_waker(&self.waker)
  }

  fn wakes(&self) -> usize {
    self.cnt.load(Ordering::Relaxed)
  }
}

fn poll_send<F>(fut: Pin<&mut F>, cx: &mut Context<'_>) -> Poll<Result<(), SendErr<u64>>>
where
  F: Future<Output = Result<(), SendErr<u64>>>,
{
  fut.poll(cx)
}

fn poll_recv<F>(fut: Pin<&mut F>, cx: &mut Context<'_>) -> Poll<Result<u64, RecvErr>>
where
  F: Future<Output = Result<u64, RecvErr>>,
{
  fut.poll(cx)
}

#[test]
fn local_spsc_roundtrip_checksum() {
  let (tx, rx) = spsc::bounded_local_async::<u64>(4);
  let mut sum = 0_u64;
  for i in 0..ROUND_CNT {
    tx.try_send(i)
      .expect("ring has room after the matching recv");
    sum += rx.try_recv().expect("the just-sent item is visible");
  }
  assert_eq!(sum, ROUND_CNT * (ROUND_CNT - 1) / 2);
}

#[test]
fn local_spsc_futures_checksum_cap_one() {
  let (mut tx, mut rx) = spsc::bounded_local_async::<u64>(1);
  let probe = Probe::new();
  let mut cx = probe.cx();
  let mut sum = 0_u64;
  for i in 0..ROUND_CNT {
    let mut send_fut = pin!(tx.send(i));
    assert!(matches!(
      send_fut.as_mut().poll(&mut cx),
      Poll::Ready(Ok(()))
    ));
    let mut recv_fut = pin!(rx.recv());
    match recv_fut.as_mut().poll(&mut cx) {
      Poll::Ready(Ok(val)) => sum += val,
      Poll::Ready(Err(RecvErr::Closed)) => panic!("recv closed on a live sender"),
      Poll::Pending => panic!("a sent item must be immediately receivable"),
    }
  }
  assert_eq!(sum, ROUND_CNT * (ROUND_CNT - 1) / 2);
  assert_eq!(probe.wakes(), 0, "alternating ends must never park");
}

#[test]
fn local_mpsc_clone_checksum() {
  let (tx, rx) = mpsc::bounded_local_async::<u64>(4);
  let tx2 = tx.clone();
  let mut sum = 0_u64;
  for i in 0..ROUND_CNT {
    tx.try_send(i).expect("room after recv");
    sum += rx.try_recv().expect("sent item visible");
    tx2.try_send(i).expect("room after recv");
    sum += rx.try_recv().expect("sent item visible");
  }
  assert_eq!(sum, 2 * (ROUND_CNT * (ROUND_CNT - 1) / 2));
  assert_eq!(tx.tx_cnt(), 2);
}

#[test]
fn local_unbounded_and_one_roundtrip() {
  let (utex, urx) = spsc::unbounded_local_async::<u64>();
  for i in 0..64 {
    utex.try_send(i).expect("unbounded push");
  }
  let mut sum = 0_u64;
  for i in 0..64 {
    sum += urx.try_recv().expect("queued item");
    assert_eq!(sum, i * (i + 1) / 2);
  }

  let (otx, orx) = mpsc::one_local_async::<u64>();
  otx.try_send(7).expect("empty one-slot handoff");
  assert!(matches!(otx.try_send(8), Err(TrySendErr::Full(8))));
  assert_eq!(orx.try_recv().expect("handed-off item"), 7);
  assert!(matches!(orx.try_recv(), Err(TryRecvErr::Empty)));
}

#[test]
fn local_send_parks_and_recv_wakes_it() {
  let (mut tx, rx) = spsc::bounded_local_async::<u64>(2);
  tx.try_send(1).expect("first slot");
  tx.try_send(2).expect("second slot");
  assert!(matches!(tx.try_send(3), Err(TrySendErr::Full(3))));

  let probe = Probe::new();
  let mut cx = probe.cx();
  let mut send_fut = pin!(tx.send(3));
  assert!(send_fut.as_mut().poll(&mut cx).is_pending());
  assert_eq!(probe.wakes(), 0, "parked without a peer wake yet");

  // One dequeue publishes free space and wakes the registered sender.
  assert_eq!(rx.try_recv().expect("front item"), 1);
  assert_eq!(probe.wakes(), 1);

  assert!(matches!(
    send_fut.as_mut().poll(&mut cx),
    Poll::Ready(Ok(()))
  ));
  assert_eq!(rx.try_recv().expect("second item"), 2);
  assert_eq!(rx.try_recv().expect("the parked item"), 3);
}

#[test]
fn local_recv_parks_and_send_wakes_it() {
  let (tx, mut rx) = spsc::bounded_local_async::<u64>(4);
  let probe = Probe::new();
  let mut cx = probe.cx();
  let mut recv_fut = pin!(rx.recv());
  assert!(recv_fut.as_mut().poll(&mut cx).is_pending());
  assert_eq!(probe.wakes(), 0);

  tx.try_send(42).expect("room in the ring");
  assert_eq!(probe.wakes(), 1);
  assert!(matches!(
    recv_fut.as_mut().poll(&mut cx),
    Poll::Ready(Ok(42))
  ));
}

#[test]
fn local_close_semantics() {
  let (tx, mut rx) = spsc::bounded_local_async::<u64>(2);
  drop(tx);
  let probe = Probe::new();
  let mut cx = probe.cx();
  {
    let mut recv_fut = pin!(rx.recv());
    assert!(matches!(
      poll_recv(recv_fut.as_mut(), &mut cx),
      Poll::Ready(Err(RecvErr::Closed))
    ));
  }
  assert!(matches!(rx.try_recv(), Err(TryRecvErr::Closed)));

  let (mut tx, rx) = spsc::bounded_local_async::<u64>(2);
  tx.try_send(9).expect("item before close");
  drop(rx);
  {
    let mut send_fut = pin!(tx.send(10));
    assert!(matches!(
      poll_send(send_fut.as_mut(), &mut cx),
      Poll::Ready(Err(SendErr(10)))
    ));
  }
  assert!(matches!(tx.try_send(10), Err(TrySendErr::Closed(10))));
}
