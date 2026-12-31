//! Behavior of the bounded single-core mpsc channel.
//!
//! Every test drives one ordering of send, poll, cancel, close and drop, and
//! tracks a `DropProbe` so a leak or a double drop fails the test instead of
//! passing silently. Wakers come from the shared `support::probe_waker` fixture,
//! whose clone, wake and drop calls are counted and can run a re-entrant
//! callback, so the re-entrancy the channel must survive is exercised directly.
//! The tests are deterministic and allocation-light so Miri can run them
//! quickly.

#[cfg(panic = "unwind")]
pub(crate) use std::panic::{AssertUnwindSafe, catch_unwind};
pub(crate) use std::{
  cell::Cell,
  pin::{Pin, pin},
  ptr,
  rc::Rc,
  task::Poll,
};

pub(crate) use hio_sync::{
  SendError, TryRecvError, TrySendError,
  mpsc::{Receiver, SendFut, Sender, channel},
};

#[path = "../support/mod.rs"]
pub(crate) mod support;

pub(crate) use support::{poll_once, probe_waker};

/// Assertion message when a panic-enabled probe waker did not panic.
#[cfg(panic = "unwind")]
pub(crate) const EXPECT_PANIC_MSG: &str = "the probe waker was expected to panic";

/// Panic message of a probe destructor configured to panic.
#[cfg(panic = "unwind")]
pub(crate) const PROBE_DROP_PANIC_MSG: &str = "probe waker destructor asked to panic";
/// Assertion message for a future that must stay pending.
pub(crate) const PENDING_MSG: &str = "the future must stay pending";
/// Assertion message for a future that must resolve.
pub(crate) const READY_MSG: &str = "the future must resolve";
/// Assertion message for a send that must succeed.
pub(crate) const SEND_MSG: &str = "the send must succeed";
/// Assertion message for a receive that must yield a value.
pub(crate) const RECV_MSG: &str = "the receive must yield a value";
/// Assertion message for a channel that must reject a full send.
pub(crate) const FULL_MSG: &str = "the channel must reject a full send";
/// Assertion message for a channel that must be empty.
pub(crate) const EMPTY_MSG: &str = "the channel must be empty";
/// Assertion message for a channel that must look closed.
pub(crate) const CLOSED_MSG: &str = "the channel must look closed";
/// Assertion message for a value that must still be alive.
pub(crate) const LIVE_MSG: &str = "the value must still be alive";
/// Assertion message for a value that must be dropped exactly once.
pub(crate) const DROP_ONCE_MSG: &str = "the value must be dropped exactly once";
/// Assertion message for a value that must not be dropped yet.
pub(crate) const NO_DROP_MSG: &str = "the value must not be dropped yet";
/// Assertion message for a wake that must not happen.
pub(crate) const NO_WAKE_MSG: &str = "no wake must happen";
/// Assertion message for a peer that must be woken exactly once.
pub(crate) const WAKE_ONE_MSG: &str = "the peer must be woken exactly once";
/// Assertion message for a waker that must be cloned exactly once.
pub(crate) const CLONE_ONE_MSG: &str = "the waker must be cloned exactly once";
/// Assertion message for a value tag that must match the send order.
pub(crate) const TAG_MSG: &str = "the value tag must match the send order";
/// Assertion message for a buffered length that must match.
pub(crate) const LEN_MSG: &str = "the buffered length must match";
/// Assertion message for a capacity that must match.
pub(crate) const CAP_MSG: &str = "the buffer capacity must match";
/// Assertion message for the requested capacity.
pub(crate) const MAX_CAP_MSG: &str = "the requested capacity must match";
/// Assertion message for a receiver that a hook must have taken.
pub(crate) const SLOT_MSG: &str = "the slot must hold the receiver";
/// Assertion message for a handle that a hook must have consumed.
pub(crate) const CONSUMED_MSG: &str = "the hook must consume the handle";
/// Assertion message for a batch that must respect its limit.
pub(crate) const LIMIT_MSG: &str = "the batch must respect its limit";

/// Panics with `msg` when `cond` is false.
pub(crate) fn ensure(cond: bool, msg: &str) {
  assert!(cond, "{msg}");
}

/// Returns the value of a ready poll.
pub(crate) fn take_ready<T>(poll: Poll<T>) -> Option<T> {
  if let Poll::Ready(val) = poll {
    Some(val)
  } else {
    None
  }
}

// ---------------------------------------------------------------------------
// Tracked value
// ---------------------------------------------------------------------------

/// Counters shared by a probe value and the test that watches it.
#[derive(Debug)]
pub(crate) struct Shared {
  /// Values currently alive.
  live: Cell<usize>,
  /// Values dropped so far.
  drop_cnt: Cell<usize>,
}

impl Shared {
  /// Creates zeroed counters.
  fn new() -> Rc<Self> {
    Rc::new(Self {
      live: Cell::new(0),
      drop_cnt: Cell::new(0),
    })
  }
}

/// Value whose drop is counted, so a leak or a double drop fails the test.
#[derive(Debug)]
pub(crate) struct DropProbe {
  /// Counters this value reports to.
  shared: Rc<Shared>,
  /// Position of this value in the expected send order.
  tag: usize,
}

impl DropProbe {
  /// Creates one live value and counts it.
  fn new(shared: &Rc<Shared>, tag: usize) -> Self {
    shared.live.set(shared.live.get() + 1);
    Self {
      shared: Rc::clone(shared),
      tag,
    }
  }
}

impl Drop for DropProbe {
  fn drop(&mut self) {
    self.shared.live.set(self.shared.live.get() - 1);
    self.shared.drop_cnt.set(self.shared.drop_cnt.get() + 1);
  }
}

/// Value that re-enters the channel from its own destructor.
///
/// Every probe holds a sender clone, so reading the channel inside `drop`
/// would panic if the receiver still borrowed the buffer while dropping its
/// leftover values.
#[derive(Debug)]
pub(crate) struct ReenterProbe {
  /// Counters this value reports to.
  shared: Rc<Shared>,
  /// Sender clone used to query the channel from `drop`.
  tx: Sender<ReenterProbe>,
}

impl ReenterProbe {
  /// Creates one live value and counts it.
  fn new(shared: &Rc<Shared>, tx: Sender<ReenterProbe>) -> Self {
    shared.live.set(shared.live.get() + 1);
    Self {
      shared: Rc::clone(shared),
      tx,
    }
  }
}

impl Drop for ReenterProbe {
  fn drop(&mut self) {
    self.shared.live.set(self.shared.live.get() - 1);
    self.shared.drop_cnt.set(self.shared.drop_cnt.get() + 1);
    // The buffer borrow must already be released when a value drops.
    ensure(self.tx.is_empty(), LEN_MSG);
    let _ = self.tx.capacity();
  }
}

/// Panics from a probe destructor, to exercise cleanup under unwind.
#[cfg(panic = "unwind")]
pub(crate) unsafe fn panic_drop(_arg: *const ()) {
  panic!("{PROBE_DROP_PANIC_MSG}");
}

// ---------------------------------------------------------------------------
// Re-entrant hook payloads
// ---------------------------------------------------------------------------

/// Context for a hook that sends one value through a stored sender.
pub(crate) struct SendCtx {
  /// Sender the hook consumes.
  tx: Cell<Option<Sender<DropProbe>>>,
  /// Counters the sent value reports to.
  shared: Rc<Shared>,
  /// Tag of the sent value.
  tag: usize,
}

/// Sends a fresh probe through the sender stored behind `arg`.
///
/// # Safety
///
/// `arg` must point to a live `SendCtx` that outlives the probe waker, and the
/// hook must run outside any borrow of its slot.
pub(crate) unsafe fn send_probe(arg: *const ()) {
  // SAFETY: the caller upholds the context contract above.
  let ctx = unsafe { &*arg.cast::<SendCtx>() };
  let Some(tx) = ctx.tx.take() else {
    return;
  };
  ensure(
    tx.try_send(DropProbe::new(&ctx.shared, ctx.tag)).is_ok(),
    SEND_MSG,
  );
}

/// Future that releases the reserved sender slot when dropped.
pub(crate) type ProbeFut<'a> = Pin<Box<SendFut<'a, DropProbe>>>;

/// Context for a hook that cancels a granted sender.
pub(crate) struct CancelCtx<'a> {
  /// Future the hook drops to release its reserved slot.
  fut: Cell<Option<ProbeFut<'a>>>,
}

/// Cancels the granted sender stored behind `arg`, releasing its slot.
///
/// # Safety
///
/// `arg` must point to a live `CancelCtx` that outlives the probe waker, and the
/// hook must run outside any borrow of its slot.
pub(crate) unsafe fn cancel_send(arg: *const ()) {
  // SAFETY: the caller upholds the context contract above.
  let ctx = unsafe { &*arg.cast::<CancelCtx<'_>>() };
  drop(ctx.fut.take());
}

/// Context for a hook that drains one value through a stored receiver.
pub(crate) struct RxCtx {
  /// Receiver the hook borrows for the duration of the call.
  rx: Cell<Option<Receiver<DropProbe>>>,
}

/// Pops one value through the receiver stored behind `arg`.
///
/// # Safety
///
/// `arg` must point to a live `RxCtx` that outlives the probe waker, and the
/// hook must run while the receiver is not borrowed by the polling future.
pub(crate) unsafe fn drain_rx(arg: *const ()) {
  // SAFETY: the caller upholds the context contract above.
  let ctx = unsafe { &*arg.cast::<RxCtx>() };
  let Some(mut rx) = ctx.rx.take() else {
    return;
  };
  let val = rx.try_recv().expect(RECV_MSG);
  drop(val);
  ctx.rx.set(Some(rx));
}

// ---------------------------------------------------------------------------
// Lazy growth and capacity
// ---------------------------------------------------------------------------

#[test]
fn lazy_growth_and_capacity() {
  let (tx, mut rx) = channel::<usize>(4);
  ensure(tx.capacity() == 0, CAP_MSG);
  ensure(rx.capacity() == 0, CAP_MSG);
  ensure(tx.max_capacity() == 4, MAX_CAP_MSG);
  ensure(rx.max_capacity() == 4, MAX_CAP_MSG);
  ensure(tx.is_empty(), EMPTY_MSG);

  for tag in 0..4 {
    tx.try_send(tag).expect(SEND_MSG);
  }
  ensure(tx.capacity() == 4, CAP_MSG);
  ensure(tx.len() == 4, LEN_MSG);
  ensure(rx.len() == 4, LEN_MSG);
  ensure(
    matches!(tx.try_send(4), Err(TrySendError::Full(4))),
    FULL_MSG,
  );

  for tag in 0..4 {
    ensure(rx.try_recv().expect(RECV_MSG) == tag, TAG_MSG);
  }
  ensure(matches!(rx.try_recv(), Err(TryRecvError::Empty)), EMPTY_MSG);

  // A larger channel grows in powers of two and never past its request.
  let (tx, mut rx) = channel::<usize>(256);
  for tag in 0..256 {
    tx.try_send(tag).expect(SEND_MSG);
  }
  ensure(tx.capacity() >= 128, CAP_MSG);
  ensure(tx.capacity() <= 256, CAP_MSG);
  for tag in 0..256 {
    ensure(rx.try_recv().expect(RECV_MSG) == tag, TAG_MSG);
  }
}

// ---------------------------------------------------------------------------
// Backpressure and FIFO wakeup
// ---------------------------------------------------------------------------

#[test]
fn backpressure_fifo() {
  let shared = Shared::new();
  let (tx, mut rx) = channel::<DropProbe>(2);
  tx.try_send(DropProbe::new(&shared, 100)).expect(SEND_MSG);
  tx.try_send(DropProbe::new(&shared, 101)).expect(SEND_MSG);

  let mut fut_li = Vec::new();
  let mut waker_li = Vec::new();
  let mut probe_li = Vec::new();
  for tag in 0..4 {
    let (waker, probe) = probe_waker();
    fut_li.push(Box::pin(tx.send(DropProbe::new(&shared, tag))));
    waker_li.push(waker);
    probe_li.push(probe);
  }
  for (fut, waker) in fut_li.iter_mut().zip(&waker_li) {
    ensure(
      matches!(poll_once(fut.as_mut(), waker), Poll::Pending),
      PENDING_MSG,
    );
  }
  ensure(shared.live.get() == 6, LIVE_MSG);
  ensure(shared.drop_cnt.get() == 0, NO_DROP_MSG);

  let first = rx.try_recv().expect(RECV_MSG);
  ensure(first.tag == 100, TAG_MSG);
  ensure(probe_li[0].wake_cnt.get() == 1, WAKE_ONE_MSG);
  ensure(probe_li[1].wake_cnt.get() == 0, NO_WAKE_MSG);
  drop(first);

  let second = rx.try_recv().expect(RECV_MSG);
  ensure(second.tag == 101, TAG_MSG);
  ensure(probe_li[1].wake_cnt.get() == 1, WAKE_ONE_MSG);
  ensure(probe_li[2].wake_cnt.get() == 0, NO_WAKE_MSG);
  drop(second);

  // Each polled grant pushes the value that frees the next sender.
  ensure(
    matches!(
      poll_once(fut_li[0].as_mut(), &waker_li[0]),
      Poll::Ready(Ok(()))
    ),
    READY_MSG,
  );
  let third = rx.try_recv().expect(RECV_MSG);
  ensure(third.tag == 0, TAG_MSG);
  ensure(probe_li[2].wake_cnt.get() == 1, WAKE_ONE_MSG);
  drop(third);

  ensure(
    matches!(
      poll_once(fut_li[1].as_mut(), &waker_li[1]),
      Poll::Ready(Ok(()))
    ),
    READY_MSG,
  );
  let fourth = rx.try_recv().expect(RECV_MSG);
  ensure(fourth.tag == 1, TAG_MSG);
  ensure(probe_li[3].wake_cnt.get() == 1, WAKE_ONE_MSG);
  drop(fourth);

  for (fut, waker) in fut_li.iter_mut().skip(2).zip(waker_li.iter().skip(2)) {
    ensure(
      matches!(poll_once(fut.as_mut(), waker), Poll::Ready(Ok(()))),
      READY_MSG,
    );
  }
  let fifth = rx.try_recv().expect(RECV_MSG);
  ensure(fifth.tag == 2, TAG_MSG);
  drop(fifth);
  let sixth = rx.try_recv().expect(RECV_MSG);
  ensure(sixth.tag == 3, TAG_MSG);
  drop(sixth);

  ensure(matches!(rx.try_recv(), Err(TryRecvError::Empty)), EMPTY_MSG);
  ensure(shared.drop_cnt.get() == 6, DROP_ONCE_MSG);
  ensure(shared.live.get() == 0, LIVE_MSG);
}

// ---------------------------------------------------------------------------
// Cancelling a sender future
// ---------------------------------------------------------------------------

#[test]
fn cancel_queued_sender() {
  let shared = Shared::new();
  let (tx, mut rx) = channel::<DropProbe>(1);
  tx.try_send(DropProbe::new(&shared, 0)).expect(SEND_MSG);

  let (waker_a, probe_a) = probe_waker();
  let (waker_b, probe_b) = probe_waker();
  let mut fut_a = Box::pin(tx.send(DropProbe::new(&shared, 1)));
  let mut fut_b = pin!(tx.send(DropProbe::new(&shared, 2)));
  ensure(
    matches!(poll_once(fut_a.as_mut(), &waker_a), Poll::Pending),
    PENDING_MSG,
  );
  ensure(
    matches!(poll_once(fut_b.as_mut(), &waker_b), Poll::Pending),
    PENDING_MSG,
  );
  ensure(probe_a.wake_cnt.get() == 0, NO_WAKE_MSG);

  drop(fut_a);
  ensure(shared.drop_cnt.get() == 1, DROP_ONCE_MSG);
  ensure(probe_b.wake_cnt.get() == 0, NO_WAKE_MSG);

  // Draining the buffered value hands the slot to the surviving sender.
  let val = rx.try_recv().expect(RECV_MSG);
  ensure(val.tag == 0, TAG_MSG);
  ensure(probe_b.wake_cnt.get() == 1, WAKE_ONE_MSG);
  drop(val);

  ensure(
    matches!(poll_once(fut_b.as_mut(), &waker_b), Poll::Ready(Ok(()))),
    READY_MSG,
  );
  let val = rx.try_recv().expect(RECV_MSG);
  ensure(val.tag == 2, TAG_MSG);
  drop(val);
  ensure(matches!(rx.try_recv(), Err(TryRecvError::Empty)), EMPTY_MSG);
  ensure(shared.drop_cnt.get() == 3, DROP_ONCE_MSG);
  ensure(shared.live.get() == 0, LIVE_MSG);
}

#[test]
fn cancel_granted_sender_relays_slot() {
  let shared = Shared::new();
  let (tx, mut rx) = channel::<DropProbe>(1);
  tx.try_send(DropProbe::new(&shared, 10)).expect(SEND_MSG);

  let (waker_a, probe_a) = probe_waker();
  let (waker_b, probe_b) = probe_waker();
  let mut fut_a = Box::pin(tx.send(DropProbe::new(&shared, 11)));
  let mut fut_b = pin!(tx.send(DropProbe::new(&shared, 12)));
  ensure(
    matches!(poll_once(fut_a.as_mut(), &waker_a), Poll::Pending),
    PENDING_MSG,
  );
  ensure(
    matches!(poll_once(fut_b.as_mut(), &waker_b), Poll::Pending),
    PENDING_MSG,
  );

  // Freeing the slot grants the front sender, which now holds the baton.
  let val = rx.try_recv().expect(RECV_MSG);
  ensure(val.tag == 10, TAG_MSG);
  ensure(probe_a.wake_cnt.get() == 1, WAKE_ONE_MSG);
  drop(val);

  // Cancelling a granted sender must relay the baton, never lose the slot.
  drop(fut_a);
  ensure(probe_b.wake_cnt.get() == 1, WAKE_ONE_MSG);
  ensure(shared.drop_cnt.get() == 2, DROP_ONCE_MSG);

  ensure(
    matches!(poll_once(fut_b.as_mut(), &waker_b), Poll::Ready(Ok(()))),
    READY_MSG,
  );
  let val = rx.try_recv().expect(RECV_MSG);
  ensure(val.tag == 12, TAG_MSG);
  drop(val);
  ensure(matches!(rx.try_recv(), Err(TryRecvError::Empty)), EMPTY_MSG);
  ensure(shared.drop_cnt.get() == 3, DROP_ONCE_MSG);
  ensure(shared.live.get() == 0, LIVE_MSG);
}

// ---------------------------------------------------------------------------
// Batch drain
// ---------------------------------------------------------------------------

#[test]
fn recv_many_limit_and_partial() {
  let shared = Shared::new();
  let (tx, mut rx) = channel::<DropProbe>(8);
  for tag in 0..3 {
    tx.try_send(DropProbe::new(&shared, tag)).expect(SEND_MSG);
  }
  let (waker, probe) = probe_waker();
  let mut out = Vec::new();
  let mut fut = rx.recv_many(&mut out, 0);
  ensure(
    matches!(poll_once(Pin::new(&mut fut), &waker), Poll::Ready(0)),
    LIMIT_MSG,
  );
  drop(fut);
  ensure(out.is_empty(), EMPTY_MSG);
  ensure(rx.len() == 3, LEN_MSG);

  let mut fut = rx.recv_many(&mut out, 2);
  ensure(
    matches!(poll_once(Pin::new(&mut fut), &waker), Poll::Ready(2)),
    LIMIT_MSG,
  );
  drop(fut);
  ensure(out.len() == 2, LEN_MSG);
  ensure(out[0].tag == 0 && out[1].tag == 1, TAG_MSG);

  let mut fut = rx.recv_many(&mut out, 5);
  ensure(
    matches!(poll_once(Pin::new(&mut fut), &waker), Poll::Ready(1)),
    LIMIT_MSG,
  );
  drop(fut);
  ensure(out.len() == 3, LEN_MSG);
  ensure(out[2].tag == 2, TAG_MSG);
  ensure(probe.wake_cnt.get() == 0, NO_WAKE_MSG);

  out.clear();
  ensure(shared.drop_cnt.get() == 3, DROP_ONCE_MSG);
  ensure(shared.live.get() == 0, LIVE_MSG);
}

#[test]
fn recv_many_wakes_send_li() {
  let shared = Shared::new();
  let (tx, mut rx) = channel::<DropProbe>(4);
  for tag in 10..14 {
    tx.try_send(DropProbe::new(&shared, tag)).expect(SEND_MSG);
  }
  let mut fut_li = Vec::new();
  let mut waker_li = Vec::new();
  let mut probe_li = Vec::new();
  for tag in 0..4 {
    let (waker, probe) = probe_waker();
    fut_li.push(Box::pin(tx.send(DropProbe::new(&shared, tag))));
    waker_li.push(waker);
    probe_li.push(probe);
  }
  for (fut, waker) in fut_li.iter_mut().zip(&waker_li) {
    ensure(
      matches!(poll_once(fut.as_mut(), waker), Poll::Pending),
      PENDING_MSG,
    );
  }

  let (waker, _) = probe_waker();
  let mut out = Vec::new();
  let mut fut = rx.recv_many(&mut out, 4);
  ensure(
    matches!(poll_once(Pin::new(&mut fut), &waker), Poll::Ready(4)),
    LIMIT_MSG,
  );
  drop(fut);
  ensure(out.len() == 4, LEN_MSG);
  for (probe, index) in probe_li.iter().zip(0..4) {
    ensure(probe.wake_cnt.get() == 1, WAKE_ONE_MSG);
    ensure(out[index].tag == index + 10, TAG_MSG);
  }
  out.clear();

  for (fut, waker) in fut_li.iter_mut().zip(&waker_li) {
    ensure(
      matches!(poll_once(fut.as_mut(), waker), Poll::Ready(Ok(()))),
      READY_MSG,
    );
  }
  let mut fut = rx.recv_many(&mut out, 4);
  ensure(
    matches!(poll_once(Pin::new(&mut fut), &waker), Poll::Ready(4)),
    LIMIT_MSG,
  );
  drop(fut);
  for (index, val) in out.iter().enumerate() {
    ensure(val.tag == index, TAG_MSG);
  }
  out.clear();
  ensure(shared.drop_cnt.get() == 8, DROP_ONCE_MSG);
  ensure(shared.live.get() == 0, LIVE_MSG);
}

#[test]
fn recv_many_after_close_drains() {
  let shared = Shared::new();
  let (tx, mut rx) = channel::<DropProbe>(4);
  for tag in 0..2 {
    tx.try_send(DropProbe::new(&shared, tag)).expect(SEND_MSG);
  }
  rx.close();
  let (waker, _) = probe_waker();
  let mut out = Vec::new();
  let mut fut = rx.recv_many(&mut out, 4);
  ensure(
    matches!(poll_once(Pin::new(&mut fut), &waker), Poll::Ready(2)),
    LIMIT_MSG,
  );
  drop(fut);
  ensure(out.len() == 2, LEN_MSG);
  out.clear();

  let mut fut = rx.recv_many(&mut out, 4);
  ensure(
    matches!(poll_once(Pin::new(&mut fut), &waker), Poll::Ready(0)),
    LIMIT_MSG,
  );
  drop(fut);
  let mut fut = rx.recv();
  ensure(
    matches!(poll_once(Pin::new(&mut fut), &waker), Poll::Ready(None)),
    CLOSED_MSG,
  );
  drop(fut);
  ensure(shared.drop_cnt.get() == 2, DROP_ONCE_MSG);
  ensure(shared.live.get() == 0, LIVE_MSG);
}

// ---------------------------------------------------------------------------
// Close and drop cleanup
// ---------------------------------------------------------------------------

#[test]
fn close_wakes_blocked_send_li() {
  let shared = Shared::new();
  let (tx, mut rx) = channel::<DropProbe>(2);
  tx.try_send(DropProbe::new(&shared, 0)).expect(SEND_MSG);
  tx.try_send(DropProbe::new(&shared, 1)).expect(SEND_MSG);

  let mut fut_li = Vec::new();
  let mut waker_li = Vec::new();
  let mut probe_li = Vec::new();
  for tag in 2..5 {
    let (waker, probe) = probe_waker();
    fut_li.push(Box::pin(tx.send(DropProbe::new(&shared, tag))));
    waker_li.push(waker);
    probe_li.push(probe);
  }
  for (fut, waker) in fut_li.iter_mut().zip(&waker_li) {
    ensure(
      matches!(poll_once(fut.as_mut(), waker), Poll::Pending),
      PENDING_MSG,
    );
  }

  rx.close();
  ensure(rx.is_closed(), CLOSED_MSG);
  ensure(tx.is_closed(), CLOSED_MSG);
  for probe in &probe_li {
    ensure(probe.wake_cnt.get() == 1, WAKE_ONE_MSG);
  }

  // Values buffered before the close stay readable, then the channel reports
  // closed instead of empty.
  let first = rx.try_recv().expect(RECV_MSG);
  ensure(first.tag == 0, TAG_MSG);
  drop(first);
  let second = rx.try_recv().expect(RECV_MSG);
  ensure(second.tag == 1, TAG_MSG);
  drop(second);
  ensure(
    matches!(rx.try_recv(), Err(TryRecvError::Closed)),
    CLOSED_MSG,
  );

  for (fut, waker) in fut_li.iter_mut().zip(&waker_li) {
    match poll_once(fut.as_mut(), waker) {
      Poll::Ready(Err(SendError(val))) => drop(val),
      _ => ensure(false, CLOSED_MSG),
    }
  }
  ensure(
    matches!(
      tx.try_send(DropProbe::new(&shared, 9)),
      Err(TrySendError::Closed(_))
    ),
    CLOSED_MSG,
  );
  let (waker, _) = probe_waker();
  let mut fut = pin!(tx.send(DropProbe::new(&shared, 9)));
  match poll_once(fut.as_mut(), &waker) {
    Poll::Ready(Err(SendError(val))) => drop(val),
    _ => ensure(false, CLOSED_MSG),
  }
  ensure(shared.drop_cnt.get() == 7, DROP_ONCE_MSG);
  ensure(shared.live.get() == 0, LIVE_MSG);
}

mod part2;
