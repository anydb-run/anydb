//! Regression tests of the armed-selector protocol on a receiver shared by
//! several selectors: a selector that leaves its wait must not disarm the
//! channel for the selectors still sleeping on it.

#![expect(
  clippy::disallowed_methods,
  reason = "the tests drive real producer and consumer threads across cores"
)]
use std::{
  future::Future,
  pin::pin,
  sync::{
    Arc, OnceLock,
    atomic::{AtomicBool, Ordering},
  },
  task::{Context, Waker},
  thread,
  time::{Duration, Instant},
};

use hio_chan::{
  AsyncTxOp, BlockTx, Rx, Select, SelectMode, SelectRx, mpmc, mpsc, sel_state::SelState,
};

use crate::support::block_on;

/// Long enough for a woken selector to win; a disarmed one runs into it.
const WAKE_MAX: Duration = Duration::from_secs(1);
/// How long a peer parks before giving up.
const PEER_PARK: Duration = Duration::from_millis(15);
/// Item sent on the shared stream.
const SHARED_VAL: usize = 7;
/// Item sent on the private stream of the leaving selector.
const PRIVATE_VAL: usize = 1;
/// Rounds a peer leaves through a timeout while the sleeper stays parked.
const TIMEOUT_ROUND_CNT: usize = 8;

/// How a selector waits on its two streams.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Leave {
  /// Block until woken.
  Park,
  /// Give up after `PEER_PARK`.
  Timeout,
  /// Block up to `WAKE_MAX`, leaving through the private stream.
  Wake,
}

/// Whether a selector blocks or stays pending in `select_async`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
  Block,
  Async,
}

/// True once a selector thread finished within `WAKE_MAX`, so a lost wake
/// fails the test instead of hanging it.
fn woke_in_time(done: &AtomicBool) -> bool {
  let deadline = Instant::now() + WAKE_MAX;
  while !done.load(Ordering::Acquire) && Instant::now() < deadline {
    thread::sleep(Duration::from_millis(1));
  }
  done.load(Ordering::Acquire)
}

/// Waits until the selector behind `slot` has published its wait state.
///
/// `arm_all(true)` runs before `wait_blocking`/`arm_async` publish the wait
/// kind, so observing a non-idle wait proves the selector already armed every
/// channel and can no longer take items in its pre-park spin.
fn wait_parked(slot: &OnceLock<Arc<SelState>>) {
  let deadline = Instant::now() + WAKE_MAX;
  loop {
    if slot.get().is_some_and(|state| state.is_waiting_sc(false)) {
      return;
    }
    assert!(Instant::now() < deadline, "a selector never parked");
    thread::yield_now();
  }
}

/// Selects on the shared `a_rx` and the private `b_rx`. Returns the join
/// handle and a flag set once the thread finished; the thread yields the item
/// it took, or `None` when it gave up.
///
/// A `hold` receiver keeps the selector alive, but disarmed, after the result
/// is published: dropping its sender releases the thread. That preserves the
/// window a peer opens by leaving its wait while still owning the selector.
fn select_shared<A, B>(
  a_rx: A,
  b_rx: B,
  slot: Arc<OnceLock<Arc<SelState>>>,
  mode: Mode,
  leave: Leave,
  hold: Option<Rx<mpsc::Ring<u8>>>,
) -> (thread::JoinHandle<Option<usize>>, Arc<AtomicBool>)
where
  A: SelectRx<Item = usize> + Send + 'static,
  B: SelectRx<Item = usize> + Send + 'static,
{
  let done = Arc::new(AtomicBool::new(false));
  let done_in = Arc::clone(&done);
  let handle = thread::spawn(move || {
    let mut sel = Select::new(SelectMode::Rr);
    sel.add(&a_rx).expect("add");
    let slot_b = sel.add(&b_rx).expect("add");
    // `OnceLock` publishes the shared state with release/acquire, so the
    // observer sees it before the selector's wait state becomes visible.
    assert!(
      slot.set(Arc::clone(sel.state())).is_ok(),
      "selector slot set twice"
    );
    let tok = match (mode, leave) {
      (Mode::Block, Leave::Park) => Some(sel.select().expect("parked selector")),
      (Mode::Block, Leave::Timeout) => sel.select_timeout(PEER_PARK).ok(),
      (Mode::Block, Leave::Wake) => Some(sel.select_timeout(WAKE_MAX).expect("woken selector")),
      (Mode::Async, _) => Some(block_on(sel.select_async()).expect("pending selector")),
    };
    let on_b = leave == Leave::Wake;
    let got = tok.map(|tok| {
      assert_eq!(
        tok.slot_idx() == slot_b,
        on_b,
        "selector woke on the wrong stream"
      );
      if on_b {
        tok.recv(&b_rx)
      } else {
        tok.recv(&a_rx)
      }
    });
    done_in.store(true, Ordering::Release);
    if let Some(hold) = hold {
      // The sender is dropped (or the channel closed) when the test releases.
      let _ = hold.recv();
    }
    got
  });
  (handle, done)
}

/// The cancellation peer: pending in `select_async` until `go` speaks, then
/// drops the future without taking anything.
///
/// Its first poll arms every channel before it blocks on `go`, so the arm and
/// the drop-triggered disarm always straddle the sleeper's wait; `go` is
/// buffered, so the sender may speak before that poll happens.
fn cancel_selector<A, B>(
  a_rx: A,
  b_rx: B,
  go: Rx<mpsc::Ring<usize>>,
  hold: Rx<mpsc::Ring<u8>>,
) -> (thread::JoinHandle<Option<usize>>, Arc<AtomicBool>)
where
  A: SelectRx<Item = usize> + Send + 'static,
  B: SelectRx<Item = usize> + Send + 'static,
{
  let done = Arc::new(AtomicBool::new(false));
  let done_in = Arc::clone(&done);
  let handle = thread::spawn(move || {
    let mut sel = Select::new(SelectMode::Rr);
    sel.add(&a_rx).expect("add");
    sel.add(&b_rx).expect("add");
    {
      // Leaving this block drops the pending future: the cancellation path.
      let mut fut = pin!(sel.select_async());
      let mut cx = Context::from_waker(Waker::noop());
      assert!(fut.as_mut().poll(&mut cx).is_pending());
      go.recv().expect("go");
    }
    done_in.store(true, Ordering::Release);
    // Same disarmed-but-alive window as [`select_shared`].
    let _ = hold.recv();
    None
  });
  (handle, done)
}

/// Runs `round_cnt` rounds on one shared stream: a sleeper parks, a peer
/// leaves by `leave`, and the sleeper must still take the shared item.
fn check_blocking<A>(shared: (impl BlockTx<usize>, A), leave: Leave, round_cnt: usize)
where
  A: SelectRx<Item = usize> + Send + Clone + 'static,
{
  let (a_tx, a_rx) = shared;
  for round in 0..round_cnt {
    // The sleeper parks first, so the peer's arm/disarm always straddles a
    // wait that is already published.
    let (sleeper_b_tx, sleeper_b_rx) = mpsc::bounded_block::<usize>(1);
    let sleeper_slot = Arc::new(OnceLock::new());
    let (sleeper, sleeper_done) = select_shared(
      a_rx.clone(),
      sleeper_b_rx,
      Arc::clone(&sleeper_slot),
      Mode::Block,
      Leave::Park,
      None,
    );
    wait_parked(&sleeper_slot);

    let (b_tx, b_rx) = mpsc::bounded_block::<usize>(1);
    let (hold_tx, hold_rx) = mpsc::bounded_block::<u8>(1);
    let peer_slot = Arc::new(OnceLock::new());
    let (peer, peer_done) = select_shared(
      a_rx.clone(),
      b_rx,
      Arc::clone(&peer_slot),
      Mode::Block,
      leave,
      Some(hold_rx),
    );
    if leave == Leave::Wake {
      // Without this the peer could take the private item in its pre-park
      // probe and never arm, leaving the shared registry untouched.
      wait_parked(&peer_slot);
      b_tx.send(PRIVATE_VAL).expect("private send");
    }
    assert!(woke_in_time(&peer_done), "peer hung in round {round}");
    // The peer left its wait but still owns the disarmed selector, so this
    // send crosses the disarm the sleeping selector must survive.
    a_tx.send(SHARED_VAL).expect("shared send");
    assert!(
      woke_in_time(&sleeper_done),
      "sleeper lost its wake in round {round}"
    );
    assert_eq!(sleeper.join().expect("sleeper"), Some(SHARED_VAL));
    drop(hold_tx);
    assert_eq!(
      peer.join().expect("peer"),
      (leave == Leave::Wake).then_some(PRIVATE_VAL),
      "peer left the wrong way in round {round}"
    );
    drop(sleeper_b_tx);
  }
}

/// The async counterpart of [`check_blocking`] for one round: the peer takes
/// its private item, or drops its pending future when `cancel` is set.
fn check_async<A>(shared: (impl AsyncTxOp<usize>, A), cancel: bool)
where
  A: SelectRx<Item = usize> + Send + Clone + 'static,
{
  let (a_tx, a_rx) = shared;
  let (sleeper_b_tx, sleeper_b_rx) = mpsc::bounded_async::<usize>(1);
  let sleeper_slot = Arc::new(OnceLock::new());
  let (sleeper, sleeper_done) = select_shared(
    a_rx.clone(),
    sleeper_b_rx,
    Arc::clone(&sleeper_slot),
    Mode::Async,
    Leave::Park,
    None,
  );
  wait_parked(&sleeper_slot);

  let (b_tx, b_rx) = mpsc::bounded_async::<usize>(1);
  let (go_tx, go_rx) = mpsc::bounded_block::<usize>(1);
  let (hold_tx, hold_rx) = mpsc::bounded_block::<u8>(1);
  let (peer, peer_done) = if cancel {
    cancel_selector(a_rx.clone(), b_rx, go_rx, hold_rx)
  } else {
    drop(go_rx);
    let peer_slot = Arc::new(OnceLock::new());
    let (peer, peer_done) = select_shared(
      a_rx.clone(),
      b_rx,
      Arc::clone(&peer_slot),
      Mode::Async,
      Leave::Wake,
      Some(hold_rx),
    );
    // The private item must find the peer armed; otherwise it never touches
    // the shared registry and the disarm under test never runs.
    wait_parked(&peer_slot);
    (peer, peer_done)
  };
  if cancel {
    go_tx.send(PRIVATE_VAL).expect("go");
  } else {
    b_tx.try_send(PRIVATE_VAL).expect("private send");
  }
  assert!(woke_in_time(&peer_done), "peer hung");
  a_tx.try_send(SHARED_VAL).expect("shared send");
  assert!(woke_in_time(&sleeper_done), "sleeper lost its wake");
  assert_eq!(sleeper.join().expect("sleeper"), Some(SHARED_VAL));
  drop(hold_tx);
  assert_eq!(peer.join().expect("peer"), (!cancel).then_some(PRIVATE_VAL));
  drop(sleeper_b_tx);
}

/// A selector leaving its wait, through its private stream or a timeout,
/// must not disarm a receiver another selector still sleeps on.
#[test]
fn select_shared_receiver_stays_armed_after_a_peer_leaves() {
  check_blocking(mpmc::bounded_block::<usize>(8), Leave::Wake, 1);
  check_blocking(mpmc::unbounded_block::<usize>(), Leave::Wake, 1);
  check_blocking(mpmc::one_block::<usize>(), Leave::Wake, 1);
  check_blocking(
    mpmc::bounded_block::<usize>(8),
    Leave::Timeout,
    TIMEOUT_ROUND_CNT,
  );
}

/// The async counterpart: a peer completing or cancelled while pending must
/// not disarm the stream another task keeps waiting on.
#[test]
fn select_async_shared_receiver_stays_armed_after_a_peer_leaves() {
  check_async(mpmc::bounded_async::<usize>(8), false);
  check_async(mpmc::unbounded_async::<usize>(), true);
}
