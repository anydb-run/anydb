//! Tests for O(1) bitmap `Select` (4 and 80 channels) and weighted `Multiplex`.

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
  task::{Context, Poll, Wake, Waker},
  thread,
};

use hio_chan::{
  Multiplex, RecvTimeoutErr, Select, SelectError, SelectMode, TryRecvErr, TrySendErr, mpmc, mpsc,
  spsc,
};

use crate::support::block_on;

#[test]
fn select_four_channels_modes_remove_and_async() {
  let (tx1, rx1) = spsc::bounded_block::<usize>(4);
  let (tx2, rx2) = mpsc::unbounded_block::<&'static str>();
  let (tx3, rx3) = mpmc::one_async::<u64>();
  let (tx4, rx4) = spsc::bounded_async::<u8>(4);

  tx2.send("hello").expect("tx2");
  tx4.try_send(7).expect("tx4");

  let mut sel = Select::new(SelectMode::Rr);
  let i1 = sel.add(&rx1).expect("add");
  let i2 = sel.add(&rx2).expect("add");
  let i3 = sel.add(&rx3).expect("add");
  let i4 = sel.add(&rx4).expect("add");
  assert_eq!(sel.active_cnt(), 4);

  let mut got_str = false;
  let mut got_u8 = false;
  for _ in 0..2 {
    let tok = sel.select().expect("ready 2");
    if tok.slot_idx() == i2 {
      assert_eq!(tok.recv(&rx2), "hello");
      got_str = true;
    } else if tok.slot_idx() == i4 {
      assert_eq!(tok.recv(&rx4), 7);
      got_u8 = true;
    } else {
      panic!("unexpected slot {}", tok.slot_idx());
    }
  }
  assert!(got_str && got_u8);
  assert_eq!(sel.try_select().err(), Some(TryRecvErr::Empty));

  // Timeout check + dynamic remove.
  assert_eq!(
    sel.select_timeout(Duration::from_millis(2)).err(),
    Some(RecvTimeoutErr::Timeout)
  );
  assert!(sel.remove(i4));
  assert_eq!(sel.active_cnt(), 3);

  // Async select receives cross-thread send on `i3`, then `drop` all senders for `Closed`.
  let h = thread::spawn(move || {
    tx3.try_send(999).expect("tx3 send");
    drop(tx1);
    drop(tx2);
    drop(tx3);
  });
  let tok = block_on(sel.select_async()).expect("async select");
  assert_eq!(tok.slot_idx(), i3);
  assert_eq!(tok.recv(&rx3), 999);
  h.join().expect("h");
  let _ = i1;
  assert!(sel.select().is_err());
}

#[test]
fn select_80_channels_multiword_bitmap_and_multiplex_weight() {
  // 80 channels exercises multi-word bitmap (> 64 bits).
  let ch_cnt = 80usize;
  let mut tx_li = Vec::with_capacity(ch_cnt);
  let mut rx_li = Vec::with_capacity(ch_cnt);
  for _ in 0..ch_cnt {
    let (tx, rx) = mpsc::bounded_block::<usize>(4);
    tx_li.push(tx);
    rx_li.push(rx);
  }

  let mut sel = Select::new(SelectMode::Bias);
  let slot_li: Vec<_> = rx_li.iter().map(|rx| sel.add(rx).expect("add")).collect();

  // Send only on slot 75 (word 1, above bit 63).
  tx_li[75].send(7500).expect("send 75");
  let tok = sel.select().expect("select 75");
  assert_eq!(tok.slot_idx(), slot_li[75]);
  assert_eq!(tok.recv(&rx_li[75]), 7500);
  drop(sel);
  drop(tx_li);

  // Multiplex 80 streams with weighted draining (weight = 4).
  let mut mux: Multiplex<mpsc::Ring<usize>> = Multiplex::new();
  let mut mtx_li = Vec::with_capacity(ch_cnt);
  for i in 0..ch_cnt {
    let mtx = mux.bounded_tx_with_weight(8, NonZeroUsize::new(4).unwrap());
    mtx.try_send(i + 1).expect("mux init send");
    mtx_li.push(mtx);
  }
  drop(mtx_li);

  let mut sum = 0usize;
  while let Ok(v) = block_on(mux.recv_async()) {
    sum += v;
  }
  assert_eq!(sum, (1..=ch_cnt).sum());
}

#[test]
fn multiplex_drop_closes_attached_senders() {
  let mut mux: Multiplex<mpsc::Ring<usize>> = Multiplex::new();
  let tx = mux.bounded_tx(2);
  tx.try_send(1).expect("first send");
  drop(mux);
  assert!(
    matches!(tx.try_send(2), Err(TrySendErr::Closed(2))),
    "a dropped multiplexer must close its senders instead of reporting a full ring"
  );
}

#[test]
#[should_panic(expected = "SelectToken must be consumed by the exact receiver")]
fn select_token_cross_channel_mismatch_panics() {
  let (tx1, rx1) = spsc::bounded_block::<usize>(2);
  let (_tx2, rx2) = spsc::bounded_block::<usize>(2);
  tx1.send(1).expect("send");
  let mut sel = Select::new(SelectMode::Bias);
  sel.add(&rx1).expect("add");
  sel.add(&rx2).expect("add");
  let tok = sel.select().expect("select");
  let _ = tok.recv(&rx2);
}

#[test]
fn unclaimed_mpmc_select_token_releases_slot_and_drops_payload() {
  let dropped = Arc::new(AtomicUsize::new(0));
  struct Track(usize, Arc<AtomicUsize>);
  impl Drop for Track {
    fn drop(&mut self) {
      self.1.fetch_add(1, Ordering::Relaxed);
    }
  }

  let (tx_ring, rx_ring) = mpmc::bounded_block::<Track>(1);
  let (tx_one, rx_one) = mpmc::one_block::<Track>();
  let (tx_seg, rx_seg) = mpmc::unbounded_block::<Track>();

  tx_ring
    .send(Track(1, Arc::clone(&dropped)))
    .expect("ring 1");
  tx_one.send(Track(2, Arc::clone(&dropped))).expect("one 2");
  tx_seg.send(Track(3, Arc::clone(&dropped))).expect("seg 3");

  let mut sel = Select::new(SelectMode::Bias);
  sel.add(&rx_ring).expect("add");
  sel.add(&rx_one).expect("add");
  sel.add(&rx_seg).expect("add");

  for _ in 0..3 {
    let tok = sel.select().expect("select claim");
    drop(tok);
  }
  drop(sel);
  // Bounded capacity-1 channels must remain reusable after dropping tokens unread.
  tx_ring
    .try_send(Track(4, Arc::clone(&dropped)))
    .expect("ring slot released");
  tx_one
    .try_send(Track(5, Arc::clone(&dropped)))
    .expect("one slot released");
  assert_eq!(rx_ring.recv().expect("recv ring").0, 4);
  assert_eq!(rx_one.recv().expect("recv one").0, 5);
  assert!(rx_seg.try_recv().is_err());
  assert_eq!(dropped.load(Ordering::Relaxed), 5);
}

#[test]
fn rr_serves_an_idle_channel_while_another_stays_busy() {
  // Retrying the previous winner is what keeps a single busy channel from
  // costing a full sweep per item, but the retries must stay bounded: a channel
  // that is ready the whole time still gets served within a few sweeps.
  let (tx_busy, rx_busy) = mpsc::unbounded_block::<u8>();
  let (tx_idle, rx_idle) = mpsc::unbounded_block::<u8>();
  let mut sel = Select::new(SelectMode::Rr);
  let busy_slot = sel.add(&rx_busy).expect("add");
  let idle_slot = sel.add(&rx_idle).expect("add");
  for _ in 0..8 {
    tx_busy.send(1).expect("fill busy");
  }
  tx_idle.send(2).expect("one idle item");
  // `busy` is refilled before every sweep, so it is ready throughout.
  let mut idle_after = None;
  for sweep in 1..=5 {
    tx_busy.send(1).expect("refill busy");
    let tok = sel.select().expect("ready");
    let slot = tok.slot_idx();
    let _ = tok.recv(if slot == busy_slot {
      &rx_busy
    } else {
      &rx_idle
    });
    assert!(slot == busy_slot || slot == idle_slot, "unexpected slot");
    if slot == idle_slot && idle_after.is_none() {
      idle_after = Some(sweep);
    }
  }
  let served = idle_after.expect("the ready channel must be served");
  assert!(served <= 4, "idle channel waited {served} sweeps");
}

#[test]
fn homogeneous_mixed_and_back_again_keeps_serving() {
  // Two same-type receivers select through the monomorphized sweep; adding a
  // third receiver of another type must fall back to the per-slot path, and
  // removing it must make the set homogeneous again without losing a wake.
  let (tx1, rx1) = spsc::bounded_async::<u8>(4);
  let (tx2, rx2) = spsc::bounded_async::<u8>(4);
  let (tx3, rx3) = mpsc::unbounded_block::<u8>();
  let mut sel = Select::new(SelectMode::Rr);
  let s1 = sel.add(&rx1).expect("add");
  let s2 = sel.add(&rx2).expect("add");
  let s3 = sel.add(&rx3).expect("add");

  // Mixed receiver types: the per-slot operation-table path serves both kinds.
  tx1.try_send(11).expect("tx1");
  tx3.send(33).expect("tx3");
  for _ in 0..2 {
    let tok = sel.try_select().expect("ready");
    let slot = tok.slot_idx();
    if slot == s1 {
      assert_eq!(tok.recv(&rx1), 11);
    } else if slot == s3 {
      assert_eq!(tok.recv(&rx3), 33);
    } else {
      panic!("unexpected slot {slot}");
    }
  }

  // Removing the odd type makes all remaining slots share one operation table.
  assert!(sel.remove(s3));
  tx2.try_send(22).expect("tx2");
  let tok = sel.try_select().expect("ready s2");
  assert_eq!(tok.slot_idx(), s2);
  assert_eq!(tok.recv(&rx2), 22);
  tx1.try_send(44).expect("tx1 again");
  let tok = sel.try_select().expect("ready s1");
  assert_eq!(tok.slot_idx(), s1);
  assert_eq!(tok.recv(&rx1), 44);
}

#[test]
fn homogeneous_claiming_sweep_releases_unread_token() {
  // Two eager-claiming receivers select through the monomorphized sweep; a
  // dropped unread token must still release its claimed slot, so the other
  // ready channel is served and the queue drains.
  let (tx1, rx1) = mpmc::one_async::<u8>();
  let (tx2, rx2) = mpmc::one_async::<u8>();
  tx1.try_send(1).expect("tx1");
  tx2.try_send(2).expect("tx2");
  let mut sel = Select::new(SelectMode::Rr);
  let s1 = sel.add(&rx1).expect("add");
  let s2 = sel.add(&rx2).expect("add");

  let first = sel.try_select().expect("first ready");
  let first_slot = first.slot_idx();
  drop(first);

  let second = sel.try_select().expect("second ready");
  let second_slot = second.slot_idx();
  assert_ne!(first_slot, second_slot);
  if second_slot == s1 {
    assert_eq!(second.recv(&rx1), 1);
    assert_eq!(first_slot, s2);
  } else {
    assert_eq!(second_slot, s2);
    assert_eq!(second.recv(&rx2), 2);
    assert_eq!(first_slot, s1);
  }
  assert_eq!(sel.try_select().err(), Some(TryRecvErr::Empty));
}

#[test]
fn duplicate_receiver_in_one_select_is_rejected() {
  // A repeated receiver must be rejected before it can overwrite the single
  // readiness hook, otherwise removing either slot would leave the other deaf.
  let (tx, rx) = spsc::bounded_block::<u32>(4);
  let mut sel = Select::new(SelectMode::Rr);
  let slot = sel.add(&rx).expect("first add");
  assert_eq!(sel.add(&rx), Err(SelectError::AlreadySelected));

  tx.send(7).expect("send");
  let tok = block_on(sel.select_async()).expect("first binding still wakes");
  assert_eq!(tok.slot_idx(), slot);
  assert_eq!(tok.recv(&rx), 7);
}

#[test]
fn single_waiter_receiver_rejects_a_second_selector() {
  // A SPSC end reports readiness through one hook; a second selector binding
  // it would silently starve the first, so it must be rejected.
  let (tx, rx) = spsc::bounded_block::<u32>(4);
  let mut first = Select::new(SelectMode::Rr);
  let mut second = Select::new(SelectMode::Rr);
  first.add(&rx).expect("first selector");
  assert_eq!(second.add(&rx), Err(SelectError::AlreadySelected));

  tx.send(9).expect("send");
  let tok = block_on(first.select_async()).expect("first selector wakes");
  assert_eq!(tok.recv(&rx), 9);
}

#[test]
fn multi_waiter_receiver_rejects_a_second_slot_in_one_selector() {
  // A kernel occupies one slot per selector: registering the same MPMC
  // receiver twice must not create a second handle that removal would orphan.
  let (tx, rx) = mpmc::bounded_block::<u32>(4);
  let mut sel = Select::new(SelectMode::Rr);
  let slot = sel.add(&rx).expect("first add");
  assert_eq!(sel.add(&rx), Err(SelectError::AlreadySelected));
  assert_eq!(sel.active_cnt(), 1);

  tx.send(5).expect("send");
  let tok = block_on(sel.select_async()).expect("first binding still wakes");
  assert_eq!(tok.slot_idx(), slot);
  assert_eq!(tok.recv(&rx), 5);
}

#[test]
fn multi_waiter_receiver_shares_two_selectors() {
  // Multi-consumer ends may stay bound to several selectors at once.
  let (tx, rx) = mpmc::one_async::<u32>();
  let mut first = Select::new(SelectMode::Rr);
  let mut second = Select::new(SelectMode::Rr);
  first.add(&rx).expect("first selector");
  second.add(&rx).expect("second selector");

  let mut first_fut = pin!(first.select_async());
  let mut second_fut = pin!(second.select_async());
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  assert!(first_fut.as_mut().poll(&mut cx).is_pending());
  assert!(second_fut.as_mut().poll(&mut cx).is_pending());

  // The `One` flavor holds a single item, so drain it through the first
  // selector before sending to the second.
  tx.try_send(1).expect("send one");
  let Poll::Ready(first_tok) = first_fut.as_mut().poll(&mut cx) else {
    panic!("first selector woke");
  };
  tx.try_send(2).expect("send two");
  let Poll::Ready(second_tok) = second_fut.as_mut().poll(&mut cx) else {
    panic!("second selector woke");
  };
  let mut got = [
    first_tok.expect("first ready").recv(&rx),
    second_tok.expect("second ready").recv(&rx),
  ];
  got.sort_unstable();
  assert_eq!(got, [1, 2]);
}

#[test]
fn multiplex_dual_wake_unarmed_drain_then_empty_park_does_not_self_wake() {
  struct CountWaker(AtomicUsize);

  impl Wake for CountWaker {
    fn wake(self: Arc<Self>) {
      self.0.fetch_add(1, Ordering::Relaxed);
    }

    fn wake_by_ref(self: &Arc<Self>) {
      self.0.fetch_add(1, Ordering::Relaxed);
    }
  }

  let mut mux: Multiplex<mpsc::Ring<u64>> = Multiplex::new();
  let tx0 = mux.bounded_tx(4);
  let tx1 = mux.bounded_tx(4);

  let wake_cnt = Arc::new(CountWaker(AtomicUsize::new(0)));
  let waker = Waker::from(Arc::clone(&wake_cnt));
  let mut cx = Context::from_waker(&waker);

  let first = {
    let mut fut = pin!(mux.recv_async());
    assert!(fut.as_mut().poll(&mut cx).is_pending(), "initial park");
    assert_eq!(wake_cnt.0.load(Ordering::Relaxed), 0);

    tx0.try_send(10).expect("send 0");
    tx1.try_send(20).expect("send 1");

    match fut.as_mut().poll(&mut cx) {
      Poll::Ready(Ok(val)) => val,
      _ => panic!("multiplex did not become ready"),
    }
  };

  let second = mux.try_recv().expect("drain second stream while unarmed");
  assert_eq!(first + second, 30);
  assert_eq!(mux.try_recv(), Err(TryRecvErr::Empty));

  let before = wake_cnt.0.load(Ordering::Relaxed);
  {
    let mut fut = pin!(mux.recv_async());
    assert!(
      fut.as_mut().poll(&mut cx).is_pending(),
      "empty mux must park directly"
    );
    assert_eq!(
      wake_cnt.0.load(Ordering::Relaxed) - before,
      0,
      "empty park after unarmed drain must not self-wake"
    );
  }
  drop((tx0, tx1));
}

#[test]
fn mux_spsc_bounded_async_tx_fan_in_and_backpressure() {
  let prod_cnt = if cfg!(miri) { 2usize } else { 4usize };
  let per_prod = if cfg!(miri) { 16usize } else { 200usize };
  let cap = 4usize;

  let mut mux: Multiplex<spsc::Ring<usize>> = Multiplex::new();
  let mut handle_li = Vec::with_capacity(prod_cnt);
  for p in 0..prod_cnt {
    let mut tx = mux.bounded_async_tx(cap);
    handle_li.push(thread::spawn(move || {
      let mut sum = 0usize;
      for i in 0..per_prod {
        let v = p * per_prod + i + 1;
        block_on(tx.send(v)).expect("spsc mux async send");
        sum += v;
      }
      sum
    }));
  }

  let mut got = 0usize;
  let mut got_sum = 0usize;
  while let Ok(v) = block_on(mux.recv_async()) {
    got_sum += v;
    got += 1;
  }
  let expect_sum: usize = handle_li.into_iter().map(|h| h.join().expect("join")).sum();
  assert_eq!(got, prod_cnt * per_prod);
  assert_eq!(got_sum, expect_sum);

  // Full-ring backpressure: send parks until `mux.recv_async` frees a slot.
  let mut mux2: Multiplex<spsc::Ring<u32>> = Multiplex::new();
  let mut tx = mux2.bounded_async_tx(1);
  assert_eq!(tx.try_send(1), Ok(()));
  assert_eq!(tx.try_send(2), Err(TrySendErr::Full(2)));
  let sender = thread::spawn(move || {
    block_on(tx.send(2)).expect("backpressure send wakes");
    tx
  });
  assert_eq!(block_on(mux2.recv_async()).expect("drain first"), 1);
  assert_eq!(block_on(mux2.recv_async()).expect("drain second"), 2);
  let tx = sender.join().expect("join backpressure sender");
  drop(tx);
  assert!(block_on(mux2.recv_async()).is_err());
}
