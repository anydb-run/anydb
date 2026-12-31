//! Selector async parking, single-wake, and capacity tests for `Select` and `Multiplex`.

use std::{
  hint::spin_loop,
  num::NonZeroUsize,
  pin::pin,
  sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
  },
  task::{Context, Poll, Wake, Waker},
  thread,
};

use hio_chan::{
  Multiplex, Select, SelectMode, error::SelectError, mpmc, mpsc, sel_state::SLOT_CAP, spsc,
};

struct CountWaker(AtomicUsize);

impl Wake for CountWaker {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::Relaxed);
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.fetch_add(1, Ordering::Relaxed);
  }
}

#[test]
fn select_wake_reports_same_thread_readiness() {
  let (tx, rx) = mpsc::bounded_block::<u64>(4);
  let mut sel = Select::new(SelectMode::Rr);
  let slot = sel.add(&rx).expect("add");
  let mut fut = pin!(sel.select_async());
  let wake_cnt = Arc::new(CountWaker(AtomicUsize::new(0)));
  let waker = Waker::from(Arc::clone(&wake_cnt));
  let mut cx = Context::from_waker(&waker);
  assert!(
    fut.as_mut().poll(&mut cx).is_pending(),
    "an empty selector must stay pending"
  );
  assert_eq!(wake_cnt.0.load(Ordering::Relaxed), 0);
  tx.try_send(7).expect("send");
  assert_eq!(wake_cnt.0.load(Ordering::Relaxed), 1);
  match fut.as_mut().poll(&mut cx) {
    Poll::Ready(Ok(tok)) => {
      assert_eq!(tok.slot_idx(), slot);
      assert_eq!(tok.recv(&rx), 7);
    }
    other => panic!("selector did not become ready: {}", other.is_ready()),
  }
}

#[test]
fn select_wake_from_other_thread_delivers_item() {
  let (tx, rx) = mpsc::bounded_block::<u64>(4);
  let mut sel = Select::new(SelectMode::Rr);
  let slot = sel.add(&rx).expect("add");
  let mut fut = pin!(sel.select_async());
  let wake_cnt = Arc::new(CountWaker(AtomicUsize::new(0)));
  let waker = Waker::from(Arc::clone(&wake_cnt));
  let mut cx = Context::from_waker(&waker);
  assert!(
    fut.as_mut().poll(&mut cx).is_pending(),
    "an empty selector must stay pending"
  );
  assert_eq!(wake_cnt.0.load(Ordering::Relaxed), 0);
  thread::scope(|scope| {
    scope.spawn(|| tx.try_send(7).expect("send"));
  });
  assert_eq!(wake_cnt.0.load(Ordering::Relaxed), 1);
  match fut.as_mut().poll(&mut cx) {
    Poll::Ready(Ok(tok)) => {
      assert_eq!(tok.slot_idx(), slot);
      assert_eq!(tok.recv(&rx), 7);
    }
    other => panic!("selector did not become ready: {}", other.is_ready()),
  }
}

/// A rejected add must not raise `word_cnt` or leave an empty overflow block.
#[test]
fn rejected_add_leaves_bitmap_untouched() {
  let mut null_li = Vec::with_capacity(64);
  for _ in 0..64 {
    null_li.push(mpmc::null_block());
  }
  let (_tx, other_rx) = spsc::bounded_block::<u32>(4);
  let mut sel = Select::new(SelectMode::Rr);
  for (_, rx) in &null_li {
    sel.add(rx).expect("fill inline word");
  }
  assert_eq!(sel.active_cnt(), 64);
  assert_eq!(sel.state().word_cnt(), 1);

  let mut other = Select::new(SelectMode::Rr);
  other.add(&other_rx).expect("bind elsewhere");
  assert_eq!(sel.add(&other_rx), Err(SelectError::AlreadySelected));
  assert_eq!(sel.state().word_cnt(), 1);
  assert_eq!(sel.active_cnt(), 64);
}

/// An empty selector parks on its first poll and again after draining its only item.
#[test]
fn empty_select_parks_without_stale_bit_self_wake() {
  let mut tx_li = Vec::with_capacity(4);
  let mut rx_li = Vec::with_capacity(4);
  for _ in 0..4 {
    let (tx, rx) = mpsc::bounded_block::<u64>(4);
    tx_li.push(tx);
    rx_li.push(rx);
  }
  let mut sel = Select::new(SelectMode::Rr);
  for rx in &rx_li {
    sel.add(rx).expect("add");
  }
  let wake_cnt = Arc::new(CountWaker(AtomicUsize::new(0)));
  let waker = Waker::from(Arc::clone(&wake_cnt));
  let mut cx = Context::from_waker(&waker);
  let state = Arc::clone(sel.state());

  {
    let mut fut = pin!(sel.select_async());
    assert!(fut.as_mut().poll(&mut cx).is_pending(), "nothing buffered");
    assert_eq!(
      wake_cnt.0.load(Ordering::Relaxed),
      0,
      "an empty selector must park without a self-wake"
    );
    assert!(!state.any_ready(), "add must not seed a stale bit");
    assert!(state.is_armed(), "the selector must park on the first poll");

    tx_li[3].try_send(99).expect("send after park");
    assert_eq!(
      wake_cnt.0.load(Ordering::Relaxed),
      1,
      "the send must be the only wake"
    );
    let tok = match fut.as_mut().poll(&mut cx) {
      Poll::Ready(Ok(tok)) => tok,
      _ => panic!("the selector did not become ready after its channel woke it"),
    };
    assert_eq!(tok.recv(&rx_li[3]), 99);
  }

  let mut fut = pin!(sel.select_async());
  assert!(fut.as_mut().poll(&mut cx).is_pending(), "empty again");
  assert_eq!(
    wake_cnt.0.load(Ordering::Relaxed),
    1,
    "the second empty park must not self-wake"
  );
  assert!(!state.any_ready(), "the drained bit stays clear");
  assert!(
    state.is_armed(),
    "the selector must park again on the first poll"
  );
}

#[test]
fn select_add_ready_and_closed_then_empty_park_does_not_self_wake() {
  let (tx0, rx0) = mpsc::bounded_block::<u64>(4);
  let (tx1, rx1) = mpsc::bounded_block::<u64>(4);
  tx0.try_send(1).expect("send 0");
  drop(tx1);

  let mut sel = Select::new(SelectMode::Rr);
  let s0 = sel.add(&rx0).expect("add 0");
  let _s1 = sel.add(&rx1).expect("add 1");

  let tok = sel.try_select().expect("ready 0");
  assert_eq!(tok.slot_idx(), s0);
  assert_eq!(tok.recv(&rx0), 1);

  let wake_cnt = Arc::new(CountWaker(AtomicUsize::new(0)));
  let waker = Waker::from(Arc::clone(&wake_cnt));
  let mut cx = Context::from_waker(&waker);
  let state = Arc::clone(sel.state());

  {
    let mut fut = pin!(sel.select_async());
    assert!(fut.as_mut().poll(&mut cx).is_pending(), "must park empty");
    assert_eq!(
      wake_cnt.0.load(Ordering::Relaxed),
      0,
      "empty park after consuming pre-seeded slot and closed peer must not self-wake"
    );
    assert!(!state.any_ready(), "bitmap must have no stale bits");
    assert!(state.is_armed(), "selector must park on first poll");
  }
  drop(tx0);
}

#[test]
fn select_dual_wake_unarmed_drain_then_empty_park_does_not_self_wake() {
  let (tx0, rx0) = mpsc::bounded_block::<u64>(4);
  let (tx1, rx1) = mpsc::bounded_block::<u64>(4);
  let mut sel = Select::new(SelectMode::Rr);
  let s0 = sel.add(&rx0).expect("add 0");
  let _s1 = sel.add(&rx1).expect("add 1");

  let wake_cnt = Arc::new(CountWaker(AtomicUsize::new(0)));
  let waker = Waker::from(Arc::clone(&wake_cnt));
  let mut cx = Context::from_waker(&waker);
  let state = Arc::clone(sel.state());

  {
    let mut fut = pin!(sel.select_async());
    assert!(fut.as_mut().poll(&mut cx).is_pending(), "initial park");
    assert_eq!(wake_cnt.0.load(Ordering::Relaxed), 0);

    tx0.try_send(10).expect("send 0");
    tx1.try_send(20).expect("send 1");

    let tok = match fut.as_mut().poll(&mut cx) {
      Poll::Ready(Ok(tok)) => tok,
      _ => panic!("selector did not become ready"),
    };
    assert_eq!(tok.slot_idx(), s0);
    assert_eq!(tok.recv(&rx0), 10);
  }

  assert_eq!(rx1.try_recv(), Ok(20));

  let before = wake_cnt.0.load(Ordering::Relaxed);
  {
    let mut fut = pin!(sel.select_async());
    assert!(fut.as_mut().poll(&mut cx).is_pending(), "must park empty");
    assert_eq!(
      wake_cnt.0.load(Ordering::Relaxed) - before,
      0,
      "empty park after unarmed drain must not self-wake"
    );
    assert!(!state.any_ready(), "stale readiness bit must be cleared");
    assert!(state.is_armed(), "selector must park on first poll");
  }
  drop((tx0, tx1));
}

#[cfg_attr(miri, ignore = "allocating 32k channels is too slow under Miri")]
#[test]
fn slot_cap_rejects_exactly_at_capacity() {
  let mut mux: Multiplex<mpsc::Ring<u8>> = Multiplex::new();
  let mut tx_li = Vec::with_capacity(SLOT_CAP);
  for _ in 0..SLOT_CAP {
    tx_li.push(mux.try_bounded_tx(1).expect("within SLOT_CAP"));
  }
  assert_eq!(
    mux.try_bounded_tx(1).err(),
    Some(SelectError::Full),
    "SLOT_CAP + 1 must fail with SelectError::Full"
  );
  assert_eq!(
    mux
      .try_bounded_tx_with_weight(1, NonZeroUsize::new(1).expect("nz"))
      .err(),
    Some(SelectError::Full)
  );
  assert_eq!(mux.try_bounded_async_tx(1).err(), Some(SelectError::Full));
  drop(tx_li);

  let mut null_li = Vec::with_capacity(SLOT_CAP + 1);
  for _ in 0..=SLOT_CAP {
    null_li.push(mpmc::null_block());
  }
  let mut sel = Select::new(SelectMode::Rr);
  for (_, rx) in &null_li[..SLOT_CAP] {
    sel.add(rx).expect("within SLOT_CAP");
  }
  assert_eq!(sel.add(&null_li[SLOT_CAP].1), Err(SelectError::Full));
}

/// When `has_ready_post_barrier` discovers readiness during `arm_async`,
/// `Select::select_async` and `Multiplex::recv_async` must emit exactly one wake.
#[test]
fn post_barrier_ready_emits_single_wake() {
  let rounds = if cfg!(miri) { 24usize } else { 400usize };

  // Exercise the real `Select::select_async` path racing producer `try_send`
  // against the `intent_armed -> arm_async -> has_ready_post_barrier` window.
  for round in 0..rounds {
    let cap = if round % 2 == 0 { 512 } else { 4 };
    let (tx, rx) = mpsc::bounded_block::<u64>(cap);
    let mut sel = Select::new(SelectMode::Rr);
    let slot = sel.add(&rx).expect("add");
    let state = Arc::clone(sel.state());
    let wake_cnt = Arc::new(CountWaker(AtomicUsize::new(0)));
    let waker = Waker::from(Arc::clone(&wake_cnt));
    let mut cx = Context::from_waker(&waker);
    let mut fut = pin!(sel.select_async());

    thread::scope(|scope| {
      scope.spawn(|| {
        while !state.intent_armed() {
          spin_loop();
        }
        assert!(tx.try_send(round as u64).is_ok());
      });
      assert!(
        fut.as_mut().poll(&mut cx).is_pending(),
        "round {round}: first poll after intent_armed must return Pending"
      );
    });
    assert_eq!(
      wake_cnt.0.load(Ordering::Acquire),
      1,
      "round {round}: Select::select_async must emit exactly one wake"
    );
    let polled = fut.as_mut().poll(&mut cx);
    assert!(
      matches!(polled, Poll::Ready(Ok(_))),
      "round {round}: Select did not deliver item"
    );
    if let Poll::Ready(Ok(tok)) = polled {
      assert_eq!(tok.slot_idx(), slot);
      assert_eq!(tok.recv(&rx), round as u64);
    }
  }

  // Exercise the real `Multiplex::recv_async` path across the same race window.
  for round in 0..rounds {
    let cap = if round % 2 == 0 { 512 } else { 4 };
    let mut mux: Multiplex<mpsc::Ring<u64>> = Multiplex::new();
    let mtx = mux.try_bounded_tx(cap).expect("try_bounded_tx");
    let state = Arc::clone(mux.state());
    let wake_cnt = Arc::new(CountWaker(AtomicUsize::new(0)));
    let waker = Waker::from(Arc::clone(&wake_cnt));
    let mut cx = Context::from_waker(&waker);
    let mut mux_fut = pin!(mux.recv_async());

    thread::scope(|scope| {
      scope.spawn(|| {
        while !state.intent_armed() {
          spin_loop();
        }
        assert!(mtx.try_send(round as u64).is_ok());
      });
      assert!(
        mux_fut.as_mut().poll(&mut cx).is_pending(),
        "round {round}: first mux poll after intent_armed must return Pending"
      );
    });
    assert_eq!(
      wake_cnt.0.load(Ordering::Acquire),
      1,
      "round {round}: Multiplex::recv_async must emit exactly one wake"
    );
    assert_eq!(
      mux_fut.as_mut().poll(&mut cx),
      Poll::Ready(Ok(round as u64))
    );
  }
}
