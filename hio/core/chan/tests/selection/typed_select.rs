//! Tests for the type-pinned homogeneous `TypedSelect`.

#![expect(
  clippy::disallowed_methods,
  reason = "the tests drive real producer, consumer and parker threads across cores"
)]
use core::{future::Future, pin::pin, sync::atomic::Ordering, time::Duration};
use std::{
  sync::Arc,
  task::{Context, Poll, Waker},
  thread,
};

use hio_chan::{AsyncRx, MAsyncTx, RecvTimeoutErr, TryRecvErr, TypedSelect, mpsc};

use crate::support::{ThreadWake, block_on};

/// Builds four same-flavored async rings, returning the receivers and senders.
type RingPair = (
  Vec<MAsyncTx<mpsc::Ring<u64>>>,
  Vec<AsyncRx<mpsc::Ring<u64>>>,
);

fn four_rings() -> RingPair {
  let mut tx_li = Vec::with_capacity(4);
  let mut rx_li = Vec::with_capacity(4);
  for _ in 0..4 {
    let (tx, rx) = mpsc::bounded_async::<u64>(8);
    tx_li.push(tx);
    rx_li.push(rx);
  }
  (tx_li, rx_li)
}

#[test]
fn typed_select_round_robin_remove_and_reuse() {
  let (tx_li, rx_li) = four_rings();
  let (tx_new, rx_new) = mpsc::bounded_async::<u64>(8);
  let mut sel = TypedSelect::new();
  for (idx, rx) in rx_li.iter().enumerate() {
    assert_eq!(sel.add(rx).expect("add"), idx, "slot order");
  }
  assert_eq!(sel.active_cnt(), 4);

  // One item per slot: the rotation must visit 0, 1, 2, 3 without skew retries.
  for (idx, tx) in tx_li.iter().enumerate() {
    tx.try_send(idx as u64 * 10).expect("seed send");
  }
  for (expect, rx) in rx_li.iter().enumerate() {
    let tok = sel.try_select().expect("one item per slot");
    assert_eq!(tok.slot_idx(), expect, "round-robin order");
    assert_eq!(tok.recv(rx), expect as u64 * 10);
  }
  assert_eq!(sel.try_select().err(), Some(TryRecvErr::Empty));

  // Removing a slot skips it and releases its index for the next `add`.
  tx_li[1].try_send(111).expect("removed slot payload");
  assert!(sel.remove(1));
  assert!(!sel.remove(1), "second remove is a no-op");
  assert_eq!(sel.active_cnt(), 3);
  assert_eq!(sel.try_select().err(), Some(TryRecvErr::Empty));

  assert_eq!(sel.add(&rx_new).expect("add"), 1, "removed index is reused");
  assert_eq!(sel.active_cnt(), 4);
  tx_new.try_send(7).expect("new slot payload");
  let tok = sel.try_select().expect("new slot ready");
  assert_eq!(tok.slot_idx(), 1);
  assert_eq!(tok.recv(&rx_new), 7);
}

#[test]
fn typed_select_closed_and_timeout() {
  let (tx_li, rx_li) = four_rings();
  let mut sel = TypedSelect::new();
  for rx in &rx_li {
    sel.add(rx).expect("add");
  }
  // Nothing buffered: the deadline fires, leaving the selector usable.
  assert_eq!(
    sel.select_timeout(Duration::from_millis(2)).err(),
    Some(RecvTimeoutErr::Timeout)
  );
  tx_li[2].try_send(5).expect("send");
  let tok = sel.select().expect("buffered item");
  assert_eq!(tok.slot_idx(), 2);
  assert_eq!(tok.recv(&rx_li[2]), 5);

  drop(tx_li);
  assert!(sel.select().is_err(), "all senders dropped");
}

#[test]
fn typed_select_async_parks_then_wakes() {
  let (tx_li, rx_li) = four_rings();
  let mut sel = TypedSelect::new();
  for rx in &rx_li {
    sel.add(rx).expect("add");
  }

  let state = ThreadWake::current();
  let waker = Waker::from(Arc::clone(&state));
  let mut cx = Context::from_waker(&waker);

  let mut fut = pin!(sel.select_async());
  assert!(fut.as_mut().poll(&mut cx).is_pending(), "nothing buffered");
  assert!(
    !state.woken.load(Ordering::Acquire),
    "an empty selector must park without a self-wake"
  );

  // The send on this thread must reach the armed selector through its waker.
  tx_li[3].try_send(99).expect("send after park");
  assert!(
    state.woken.swap(false, Ordering::AcqRel),
    "sending marks the armed selector ready"
  );

  let tok = match fut.as_mut().poll(&mut cx) {
    Poll::Ready(res) => res.expect("ready after wake"),
    Poll::Pending => panic!("selector stayed parked after its channel woke it"),
  };
  assert_eq!(tok.slot_idx(), 3);
  assert_eq!(tok.recv(&rx_li[3]), 99);
}

#[test]
fn typed_select_async_cross_thread() {
  let mut tx_li = Vec::with_capacity(4);
  let mut rx_li = Vec::with_capacity(4);
  for _ in 0..4 {
    let (tx, rx) = mpsc::bounded_block_async::<u64>(8);
    tx_li.push(tx);
    rx_li.push(rx);
  }
  let mut sel = TypedSelect::new();
  for rx in &rx_li {
    sel.add(rx).expect("add");
  }

  const PER_CH: u64 = 25;
  let handle = thread::spawn(move || {
    for i in 0..PER_CH {
      for tx in &tx_li {
        tx.send(i).expect("cross-thread send");
      }
    }
    drop(tx_li);
  });

  let mut got = vec![0u64; 4];
  let mut total = 0u64;
  loop {
    match block_on(sel.select_async()) {
      Ok(tok) => {
        let idx = tok.slot_idx();
        total = total.wrapping_add(tok.recv(&rx_li[idx]));
        got[idx] += 1;
        if got.iter().sum::<u64>() == 4 * PER_CH {
          break;
        }
      }
      Err(_) => break,
    }
  }
  handle.join().expect("producer thread");
  assert!(
    got.iter().all(|&g| g > 0),
    "every channel contributes: {got:?}"
  );
  assert_eq!(total, (0..PER_CH).sum::<u64>() * 4);
  assert!(sel.select().is_err(), "all senders dropped");
}
