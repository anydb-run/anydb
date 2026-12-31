//! Regression coverage for the HG1_34 core contract fixes in `hio_chan`.

use core::{
  error::Error,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{
  sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
  },
  task::Wake,
};

use hio_chan::{
  InlineWaitGroup, RecvErr, RecvTimeoutErr, SinkErr, TryRecvErr, WaitGroup, mpsc, spsc,
  stream::AsyncSink,
};
use hio_queue::{
  OneshotRecvTimeoutErr, RecvErr as HioQueueRecvErr, TryRecvErr as HioQueueTryRecvErr,
};

/// Waker that counts how many times the runtime woke the registered task.
struct CountWaker(AtomicUsize);

impl Wake for CountWaker {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::Relaxed);
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.fetch_add(1, Ordering::Relaxed);
  }
}

/// Waker that re-enters its wait group from inside the wake callback, proving
/// the wake path neither holds the waiter lock nor leaves a stale async bit.
struct ReentrantWaker {
  iwg: Arc<InlineWaitGroup<0>>,
  wakes: AtomicUsize,
  nested_ready: AtomicUsize,
}

impl Wake for ReentrantWaker {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.wakes.fetch_add(1, Ordering::Relaxed);
    let nw = Waker::noop();
    let mut cx = Context::from_waker(nw);
    let mut nested = pin!(self.iwg.wait_async());
    if matches!(nested.as_mut().poll(&mut cx), Poll::Ready(())) {
      self.nested_ready.fetch_add(1, Ordering::Relaxed);
    }
  }
}

#[test]
fn async_sink_pending_rejects_a_new_item_without_losing_either_payload() {
  let (mut atx, arx) = spsc::bounded_async::<u64>(1);
  let nw = Waker::noop();
  let mut cx = Context::from_waker(nw);
  let mut sink = pin!(AsyncSink::new(&mut atx));

  assert_eq!(
    sink.as_mut().poll_send(Some(1), &mut cx),
    Poll::Ready(Ok(()))
  );
  // The single slot is taken, so the second send parks.
  assert_eq!(sink.as_mut().poll_send(Some(7), &mut cx), Poll::Pending);

  // A new item polled while the send is still parked comes back untouched.
  let rejected = sink.as_mut().poll_send(Some(8), &mut cx);
  assert_eq!(rejected, Poll::Ready(Err(SinkErr::Busy(8))));
  assert!(rejected.is_ready());
  match rejected {
    Poll::Ready(Err(err)) => assert!(err.is_busy()),
    _ => panic!("pending sink must reject a second item"),
  }

  // Draining the receiver lets the parked send finish with its own payload.
  assert_eq!(arx.try_recv(), Ok(1));
  assert_eq!(sink.as_mut().poll_send(None, &mut cx), Poll::Ready(Ok(())));
  assert_eq!(arx.try_recv(), Ok(7));
  assert!(matches!(arx.try_recv(), Err(TryRecvErr::Empty)));

  // An idle sink still reports `Idle` instead of accepting a phantom send.
  assert_eq!(
    sink.as_mut().poll_send(None, &mut cx),
    Poll::Ready(Err(SinkErr::Idle))
  );
}

#[test]
fn wait_async_completion_and_cancellation_leave_no_stale_async_wait() {
  let wg = WaitGroup::<()>::new();
  let guard = wg.guard();
  let nw = Waker::noop();
  let mut cx = Context::from_waker(nw);

  // A cancelled wait publishes the async bit and drops its registration.
  {
    let mut fut = pin!(wg.wait_async());
    assert!(fut.as_mut().poll(&mut cx).is_pending());
  }
  drop(guard);

  // The next wait completes on the first poll and clears its own bit again.
  let mut fut = pin!(wg.wait_async());
  assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Ready(())));

  // A later wait still wakes on a real completion after those rounds. The
  // completion edge runs on this single core: dropping the guard invokes the
  // registered waker once and the re-poll then observes readiness.
  let wake_cnt = Arc::new(CountWaker(AtomicUsize::new(0)));
  let waker = Waker::from(Arc::clone(&wake_cnt));
  let mut waker_cx = Context::from_waker(&waker);
  let guard = wg.guard();
  {
    let mut fut = pin!(wg.wait_async());
    assert!(fut.as_mut().poll(&mut waker_cx).is_pending());
    drop(guard);
    assert_eq!(wake_cnt.0.load(Ordering::Relaxed), 1);
    assert!(matches!(fut.as_mut().poll(&mut waker_cx), Poll::Ready(())));
  }

  // Re-registering after a completed wait retires the old slot cleanly: the
  // next wait parks again and wakes on its own completion edge.
  let guard = wg.guard();
  {
    let mut fut = pin!(wg.wait_async());
    assert!(fut.as_mut().poll(&mut waker_cx).is_pending());
    drop(guard);
    assert_eq!(wake_cnt.0.load(Ordering::Relaxed), 2);
    assert!(matches!(fut.as_mut().poll(&mut waker_cx), Poll::Ready(())));
  }

  // Re-entrant wake: the nested wait registered inside the wake callback sees
  // the completed count immediately instead of blocking on the waiter list.
  let iwg = Arc::new(InlineWaitGroup::<0>::new());
  iwg.add(1);
  let reentrant = Arc::new(ReentrantWaker {
    iwg: Arc::clone(&iwg),
    wakes: AtomicUsize::new(0),
    nested_ready: AtomicUsize::new(0),
  });
  let waker = Waker::from(Arc::clone(&reentrant));
  let mut waker_cx = Context::from_waker(&waker);
  {
    let mut fut = pin!(iwg.wait_async());
    assert!(fut.as_mut().poll(&mut waker_cx).is_pending());
    iwg.done();
    assert_eq!(reentrant.wakes.load(Ordering::Relaxed), 1);
    assert_eq!(reentrant.nested_ready.load(Ordering::Relaxed), 1);
    assert!(matches!(fut.as_mut().poll(&mut waker_cx), Poll::Ready(())));
  }
}

#[test]
fn chan_receive_errors_are_the_queue_oneshot_errors() {
  let empty: TryRecvErr = HioQueueTryRecvErr::Empty;
  assert_eq!(empty, TryRecvErr::Empty);
  assert_eq!(TryRecvErr::Closed.to_string(), "channel is closed");

  let recv: RecvErr = HioQueueRecvErr::Closed;
  assert_eq!(recv, RecvErr::Closed);
  assert_eq!(recv.to_string(), "channel is closed");

  let timeout: RecvTimeoutErr = OneshotRecvTimeoutErr::Timeout;
  assert_eq!(timeout, RecvTimeoutErr::Timeout);
  assert_eq!(timeout.to_string(), "channel recv timed out");

  let as_err: &dyn Error = &RecvTimeoutErr::Closed;
  assert_eq!(as_err.to_string(), "channel is closed");

  // The error shapes stay usable on the channel's own receive paths.
  let (tx, rx) = mpsc::bounded_async::<u8>(1);
  drop(tx);
  assert_eq!(rx.try_recv(), Err(TryRecvErr::Closed));
  drop(rx);
}
