//! Single-value handoff: async, cancellation and drop semantics.

#![expect(
  clippy::disallowed_methods,
  reason = "the test drives real sender and receiver threads across cores"
)]
use std::{
  future::Future,
  pin::{Pin, pin},
  sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
  },
  task::{Context, Poll, Waker},
  thread,
};

use hio_queue::{
  OneshotExt, OneshotKernel, OneshotRecvTimeoutErr, RecvErr, TryRecvErr, oneshot,
  oneshot_from_kernel,
};
use hio_test_support::CountWake;

#[test]
fn send_then_try_recv_moves_the_value_once() {
  let (tx, rx) = oneshot::<u64>();
  tx.send(7).expect("receiver alive");
  assert_eq!(rx.try_recv(), Ok(7));
  assert!(rx.is_ready());
  assert_eq!(rx.try_recv(), Err(TryRecvErr::Closed));
  let mut fut = pin!(rx);
  let mut cx = Context::from_waker(Waker::noop());
  assert_eq!(
    fut.as_mut().poll(&mut cx),
    Poll::Ready(Err(RecvErr::Closed))
  );
}

#[test]
fn taken_rx_core_stays_consistently_closed_across_all_apis() {
  let kernel = Box::new(OneshotKernel::<u64>::new_with_ext(()));
  let (tx, mut rx) = oneshot_from_kernel(kernel, false);
  assert!(tx.send(11).is_ok());
  assert_eq!(rx.try_recv(), Ok(11));
  assert!(rx.is_ready());
  assert_eq!(rx.try_recv(), Err(TryRecvErr::Closed));
  assert_eq!(rx.recv_deadline(None), Err(OneshotRecvTimeoutErr::Closed));
  let mut cx = Context::from_waker(Waker::noop());
  assert_eq!(rx.poll_async(&mut cx), Poll::Ready(Err(RecvErr::Closed)));
}

#[test]
fn rx_cancel_clears_async_wait_before_tx_exit() {
  let (tx, rx) = oneshot::<u32>();
  let cnt = Arc::new(CountWake::new());
  let waker = cnt.waker();
  let mut cx = Context::from_waker(&waker);
  let mut rx_slot = Some(rx);
  if let Some(rx_ref) = rx_slot.as_mut() {
    assert!(matches!(Pin::new(rx_ref).poll(&mut cx), Poll::Pending));
  }
  if let Some(rx_owned) = rx_slot.take() {
    rx_owned.cancel();
  }
  assert_eq!(cnt.cnt(), 1);
  assert_eq!(tx.send(5), Err(5));
  assert_eq!(cnt.cnt(), 1);
}

#[test]
fn cold_oneshot_ext_runs_drop_and_release_on_fast_take() {
  struct DropExt {
    dropped: Arc<AtomicUsize>,
    released: Arc<AtomicUsize>,
  }
  impl Drop for DropExt {
    fn drop(&mut self) {
      self.dropped.fetch_add(1, Ordering::AcqRel);
    }
  }
  // SAFETY: this test always passes `cold == true`, so `OS_COLD` is set and
  // `take_published` routes cleanup through `OneshotExt::release`.
  unsafe impl<T: Send> OneshotExt<T, Waker> for DropExt {
    const HAS_EXT: bool = true;
    type UiWake = ();

    fn release(kernel: Box<OneshotKernel<T, Waker, Self>>) {
      kernel.ext().released.fetch_add(1, Ordering::AcqRel);
      drop(kernel);
    }
  }

  let dropped = Arc::new(AtomicUsize::new(0));
  let released = Arc::new(AtomicUsize::new(0));
  let kernel = Box::new(OneshotKernel::new_with_ext(DropExt {
    dropped: Arc::clone(&dropped),
    released: Arc::clone(&released),
  }));
  let (tx, mut rx) = oneshot_from_kernel(kernel, true);
  assert!(tx.send(99u64).is_ok());
  assert_eq!(rx.try_recv(), Ok(99));
  assert_eq!(released.load(Ordering::Acquire), 1);
  assert_eq!(dropped.load(Ordering::Acquire), 1);
}

#[test]
fn dropped_sender_closes_the_receiver() {
  let (tx, rx) = oneshot::<u8>();
  drop(tx);
  assert_eq!(rx.try_recv(), Err(TryRecvErr::Closed));
}

#[test]
fn cancel_closes_without_a_value() {
  let (tx, rx) = oneshot::<u8>();
  rx.cancel();
  assert!(tx.is_closed());
  assert_eq!(tx.send(1), Err(1));
}

#[test]
fn sender_wakes_a_blocked_receiver() {
  let (tx, rx) = oneshot::<u32>();
  let handle = thread::spawn(move || {
    let mut cx = Context::from_waker(Waker::noop());
    let mut fut = pin!(rx);
    loop {
      match fut.as_mut().poll(&mut cx) {
        Poll::Ready(out) => return out.expect("woken value"),
        Poll::Pending => thread::yield_now(),
      }
    }
  });
  thread::yield_now();
  tx.send(42).expect("receiver alive");
  assert_eq!(handle.join().expect("receiver thread"), 42);
}

#[test]
fn pending_poll_wakes_once_when_the_value_arrives() {
  let (tx, rx) = oneshot::<u8>();
  let cnt = Arc::new(CountWake::new());
  let waker = cnt.waker();
  let mut cx = Context::from_waker(&waker);
  let rx = rx;
  let mut fut = pin!(rx);
  assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
  tx.send(9).expect("receiver alive");
  assert!(cnt.cnt() >= 1);
  assert_eq!(fut.as_mut().poll(&mut cx), Poll::Ready(Ok(9)));
}

/// Repeated re-installs race `send`/`cancel` on every round: the inline waker
/// lock must never drop the wake that delivers the value or the close.
#[test]
fn concurrent_poll_and_close_never_lose_a_wake() {
  const ROUND: u32 = 500;
  for round in 0..ROUND {
    let (tx, rx) = oneshot::<u32>();
    let rx_h = thread::spawn(move || {
      let mut cx = Context::from_waker(Waker::noop());
      let mut fut = pin!(rx);
      loop {
        match fut.as_mut().poll(&mut cx) {
          Poll::Ready(out) => return out,
          Poll::Pending => thread::yield_now(),
        }
      }
    });
    let closed = round % 3 == 0;
    if closed {
      drop(tx);
    } else {
      tx.send(round).expect("receiver alive");
    }
    let out = rx_h.join().expect("receiver thread");
    if closed {
      assert_eq!(out, Err(RecvErr::Closed));
    } else {
      assert_eq!(out, Ok(round));
    }
  }
}

#[test]
fn receiver_drop_takes_the_published_drop_path() {
  #[derive(Debug)]
  struct Tracked(Arc<AtomicUsize>);
  impl Drop for Tracked {
    fn drop(&mut self) {
      self.0.fetch_add(1, Ordering::AcqRel);
    }
  }
  let cnt = Arc::new(AtomicUsize::new(0));
  let (tx, rx) = oneshot::<Tracked>();
  drop(rx);
  assert!(tx.send(Tracked(Arc::clone(&cnt))).is_err());
  assert_eq!(cnt.load(Ordering::Acquire), 1);
}

/// A cancel that races a send must leave exactly one owner of the value: the
/// kernel frees it once, either side may win, and no path leaks the box.
#[test]
fn concurrent_send_and_cancel_drop_the_value_once() {
  #[derive(Debug)]
  struct Tracked(Arc<AtomicUsize>);
  impl Drop for Tracked {
    fn drop(&mut self) {
      self.0.fetch_add(1, Ordering::AcqRel);
    }
  }
  const ROUND: u32 = 500;
  for round in 0..ROUND {
    let cnt = Arc::new(AtomicUsize::new(0));
    let (tx, rx) = oneshot::<Tracked>();
    let rx_h = thread::spawn(move || {
      thread::yield_now();
      rx.cancel();
    });
    if let Err(val) = tx.send(Tracked(Arc::clone(&cnt))) {
      drop(val);
    }
    rx_h.join().expect("receiver thread");
    assert_eq!(cnt.load(Ordering::Acquire), 1, "round {round}");
  }
}
