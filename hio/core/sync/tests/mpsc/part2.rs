use super::*;

#[test]
fn receiver_drop_clears_buffer() {
  let shared = Shared::new();
  let (tx, rx) = channel::<DropProbe>(4);
  for tag in 0..3 {
    tx.try_send(DropProbe::new(&shared, tag)).expect(SEND_MSG);
  }
  ensure(shared.live.get() == 3, LIVE_MSG);
  drop(rx);
  ensure(shared.drop_cnt.get() == 3, DROP_ONCE_MSG);
  ensure(shared.live.get() == 0, LIVE_MSG);
  ensure(tx.is_closed(), CLOSED_MSG);
}

#[test]
fn receiver_drop_is_reentrant() {
  let shared = Shared::new();
  let (tx, rx) = channel::<ReenterProbe>(4);
  for _ in 0..2 {
    tx.try_send(ReenterProbe::new(&shared, tx.clone()))
      .expect(SEND_MSG);
  }
  ensure(shared.live.get() == 2, LIVE_MSG);
  // Each value queries the channel from its destructor, so a buffer borrow
  // still held by `Receiver::drop` would panic here.
  drop(rx);
  ensure(shared.drop_cnt.get() == 2, DROP_ONCE_MSG);
  ensure(shared.live.get() == 0, LIVE_MSG);
}

// ---------------------------------------------------------------------------
// Last sender drop wakes the receiver
// ---------------------------------------------------------------------------

#[test]
fn last_sender_wakes_recv() {
  let (tx, mut rx) = channel::<DropProbe>(4);
  let tx_clone = tx.clone();
  let (waker, probe) = probe_waker();
  let mut fut = rx.recv();
  ensure(
    matches!(poll_once(Pin::new(&mut fut), &waker), Poll::Pending),
    PENDING_MSG,
  );
  // The waker stays registered in the channel after the future is dropped.
  drop(fut);
  drop(tx_clone);
  ensure(probe.wake_cnt.get() == 0, NO_WAKE_MSG);
  ensure(!rx.is_closed(), CLOSED_MSG);
  drop(tx);
  ensure(probe.wake_cnt.get() == 1, WAKE_ONE_MSG);
  ensure(rx.is_closed(), CLOSED_MSG);
  let mut fut = rx.recv();
  ensure(
    matches!(poll_once(Pin::new(&mut fut), &waker), Poll::Ready(None)),
    CLOSED_MSG,
  );
  drop(fut);
}

#[test]
fn last_sender_wakes_recv_many() {
  let (tx, mut rx) = channel::<DropProbe>(4);
  let tx_clone = tx.clone();
  let (waker, probe) = probe_waker();
  let mut out = Vec::new();
  let mut fut = rx.recv_many(&mut out, 2);
  ensure(
    matches!(poll_once(Pin::new(&mut fut), &waker), Poll::Pending),
    PENDING_MSG,
  );
  drop(tx_clone);
  ensure(probe.wake_cnt.get() == 0, NO_WAKE_MSG);
  drop(tx);
  ensure(probe.wake_cnt.get() == 1, WAKE_ONE_MSG);
  ensure(
    matches!(poll_once(Pin::new(&mut fut), &waker), Poll::Ready(0)),
    CLOSED_MSG,
  );
  drop(fut);
  ensure(out.is_empty(), EMPTY_MSG);
}

// ---------------------------------------------------------------------------
// Capacity auto-shrink
// ---------------------------------------------------------------------------

#[test]
fn capacity_auto_shrink() {
  let (tx, mut rx) = channel::<usize>(256);
  for tag in 0..256 {
    tx.try_send(tag).expect(SEND_MSG);
  }
  ensure(rx.capacity() == 256, CAP_MSG);

  // Drain down to a quarter occupancy and keep popping there.
  for tag in 0..224 {
    ensure(rx.try_recv().expect(RECV_MSG) == tag, TAG_MSG);
  }
  ensure(rx.len() == 32, LEN_MSG);
  for tag in 0..128 {
    tx.try_send(tag).expect(SEND_MSG);
    let _ = rx.try_recv().expect(RECV_MSG);
  }
  ensure(rx.capacity() <= 128, CAP_MSG);

  // Drain to an eighth occupancy, then shrink twice more towards the floor.
  for _ in 0..16 {
    let _ = rx.try_recv().expect(RECV_MSG);
  }
  ensure(rx.len() == 16, LEN_MSG);
  for tag in 0..128 {
    tx.try_send(tag).expect(SEND_MSG);
    let _ = rx.try_recv().expect(RECV_MSG);
  }
  ensure(rx.capacity() == 32, CAP_MSG);
}

// ---------------------------------------------------------------------------
// Re-entrant waker hooks around refresh
// ---------------------------------------------------------------------------

#[test]
fn send_refresh_clone_hook() {
  let shared = Shared::new();
  let (tx, rx) = channel::<DropProbe>(1);
  tx.try_send(DropProbe::new(&shared, 0)).expect(SEND_MSG);
  let (old_waker, old_probe) = probe_waker();
  let (new_waker, new_probe) = probe_waker();
  let mut fut = pin!(tx.send(DropProbe::new(&shared, 1)));
  ensure(
    matches!(poll_once(fut.as_mut(), &old_waker), Poll::Pending),
    PENDING_MSG,
  );
  let ctx = RxCtx {
    rx: Cell::new(Some(rx)),
  };
  new_probe.clone_hook.set(Some(drain_rx));
  new_probe.arg.set(ptr::from_ref(&ctx).cast());
  ensure(
    matches!(poll_once(fut.as_mut(), &new_waker), Poll::Ready(Ok(()))),
    READY_MSG,
  );
  ensure(new_probe.clone_cnt.get() == 1, CLONE_ONE_MSG);
  // Draining the buffer granted this sender and woke the stored old waker.
  ensure(old_probe.wake_cnt.get() == 1, WAKE_ONE_MSG);
  ensure(new_probe.wake_cnt.get() == 0, NO_WAKE_MSG);
  let mut rx = ctx.rx.take().expect(SLOT_MSG);
  let val = rx.try_recv().expect(RECV_MSG);
  ensure(val.tag == 1, TAG_MSG);
  drop(val);
  ensure(shared.drop_cnt.get() == 2, DROP_ONCE_MSG);
  ensure(shared.live.get() == 0, LIVE_MSG);
}

#[test]
fn send_refresh_drop_hook() {
  let shared = Shared::new();
  let (tx, rx) = channel::<DropProbe>(1);
  tx.try_send(DropProbe::new(&shared, 0)).expect(SEND_MSG);
  let (old_waker, old_probe) = probe_waker();
  let (new_waker, new_probe) = probe_waker();
  let mut fut = pin!(tx.send(DropProbe::new(&shared, 1)));
  ensure(
    matches!(poll_once(fut.as_mut(), &old_waker), Poll::Pending),
    PENDING_MSG,
  );
  let ctx = RxCtx {
    rx: Cell::new(Some(rx)),
  };
  old_probe.drop_hook.set(Some(drain_rx));
  old_probe.arg.set(ptr::from_ref(&ctx).cast());
  ensure(
    matches!(poll_once(fut.as_mut(), &new_waker), Poll::Ready(Ok(()))),
    READY_MSG,
  );
  // The refresh stored the new waker, so draining the buffer wakes it.
  ensure(new_probe.wake_cnt.get() == 1, WAKE_ONE_MSG);
  // The waker outlives the context, so disarm the hook before it drops.
  old_probe.drop_hook.set(None);
  let mut rx = ctx.rx.take().expect(SLOT_MSG);
  let val = rx.try_recv().expect(RECV_MSG);
  ensure(val.tag == 1, TAG_MSG);
  drop(val);
  ensure(shared.drop_cnt.get() == 2, DROP_ONCE_MSG);
  ensure(shared.live.get() == 0, LIVE_MSG);
}

#[test]
fn recv_refresh_clone_hook() {
  let shared = Shared::new();
  let (tx, mut rx) = channel::<DropProbe>(4);
  let (old_waker, old_probe) = probe_waker();
  let (new_waker, new_probe) = probe_waker();
  let mut fut = rx.recv();
  ensure(
    matches!(poll_once(Pin::new(&mut fut), &old_waker), Poll::Pending),
    PENDING_MSG,
  );
  let ctx = SendCtx {
    tx: Cell::new(Some(tx)),
    shared: Rc::clone(&shared),
    tag: 7,
  };
  new_probe.clone_hook.set(Some(send_probe));
  new_probe.arg.set(ptr::from_ref(&ctx).cast());
  let val = take_ready(poll_once(Pin::new(&mut fut), &new_waker))
    .flatten()
    .expect(RECV_MSG);
  ensure(val.tag == 7, TAG_MSG);
  ensure(new_probe.clone_cnt.get() == 1, CLONE_ONE_MSG);
  // The clone hook sent while the old waker was still stored, so the send
  // consumed and woke that clone.
  ensure(old_probe.wake_cnt.get() == 1, WAKE_ONE_MSG);
  ensure(ctx.tx.take().is_none(), CONSUMED_MSG);
  drop(val);
  drop(fut);
  ensure(shared.drop_cnt.get() == 1, DROP_ONCE_MSG);
  ensure(shared.live.get() == 0, LIVE_MSG);
}

#[test]
fn recv_refresh_drop_hook() {
  let shared = Shared::new();
  let (tx, mut rx) = channel::<DropProbe>(4);
  let (old_waker, old_probe) = probe_waker();
  let (new_waker, new_probe) = probe_waker();
  let mut fut = rx.recv();
  ensure(
    matches!(poll_once(Pin::new(&mut fut), &old_waker), Poll::Pending),
    PENDING_MSG,
  );
  let ctx = SendCtx {
    tx: Cell::new(Some(tx)),
    shared: Rc::clone(&shared),
    tag: 8,
  };
  old_probe.drop_hook.set(Some(send_probe));
  old_probe.arg.set(ptr::from_ref(&ctx).cast());
  let val = take_ready(poll_once(Pin::new(&mut fut), &new_waker))
    .flatten()
    .expect(RECV_MSG);
  ensure(val.tag == 8, TAG_MSG);
  // The refresh stored the new waker before the old one dropped, so the send
  // woke that new clone.
  ensure(new_probe.wake_cnt.get() == 1, WAKE_ONE_MSG);
  ensure(ctx.tx.take().is_none(), CONSUMED_MSG);
  old_probe.drop_hook.set(None);
  drop(val);
  drop(fut);
  ensure(shared.drop_cnt.get() == 1, DROP_ONCE_MSG);
  ensure(shared.live.get() == 0, LIVE_MSG);
}

#[test]
fn recv_many_refresh_clone_hook() {
  let shared = Shared::new();
  let (tx, mut rx) = channel::<DropProbe>(4);
  let (old_waker, old_probe) = probe_waker();
  let (new_waker, new_probe) = probe_waker();
  let mut out = Vec::new();
  let mut fut = rx.recv_many(&mut out, 2);
  ensure(
    matches!(poll_once(Pin::new(&mut fut), &old_waker), Poll::Pending),
    PENDING_MSG,
  );
  let ctx = SendCtx {
    tx: Cell::new(Some(tx)),
    shared: Rc::clone(&shared),
    tag: 9,
  };
  new_probe.clone_hook.set(Some(send_probe));
  new_probe.arg.set(ptr::from_ref(&ctx).cast());
  ensure(
    matches!(poll_once(Pin::new(&mut fut), &new_waker), Poll::Ready(1)),
    LIMIT_MSG,
  );
  // The clone hook sent while the old waker was still stored, so the send
  // consumed and woke that clone.
  ensure(old_probe.wake_cnt.get() == 1, WAKE_ONE_MSG);
  ensure(new_probe.wake_cnt.get() == 0, NO_WAKE_MSG);
  ensure(ctx.tx.take().is_none(), CONSUMED_MSG);
  drop(fut);
  ensure(out.len() == 1 && out[0].tag == 9, TAG_MSG);
  out.clear();
  ensure(shared.drop_cnt.get() == 1, DROP_ONCE_MSG);
  ensure(shared.live.get() == 0, LIVE_MSG);
}

#[test]
fn recv_many_refresh_drop_hook() {
  let shared = Shared::new();
  let (tx, mut rx) = channel::<DropProbe>(4);
  let (old_waker, old_probe) = probe_waker();
  let (new_waker, new_probe) = probe_waker();
  let mut out = Vec::new();
  let mut fut = rx.recv_many(&mut out, 2);
  ensure(
    matches!(poll_once(Pin::new(&mut fut), &old_waker), Poll::Pending),
    PENDING_MSG,
  );
  let ctx = SendCtx {
    tx: Cell::new(Some(tx)),
    shared: Rc::clone(&shared),
    tag: 9,
  };
  old_probe.drop_hook.set(Some(send_probe));
  old_probe.arg.set(ptr::from_ref(&ctx).cast());
  ensure(
    matches!(poll_once(Pin::new(&mut fut), &new_waker), Poll::Ready(1)),
    LIMIT_MSG,
  );
  ensure(new_probe.wake_cnt.get() == 1, WAKE_ONE_MSG);
  ensure(ctx.tx.take().is_none(), CONSUMED_MSG);
  old_probe.drop_hook.set(None);
  drop(fut);
  ensure(out.len() == 1 && out[0].tag == 9, TAG_MSG);
  out.clear();
  ensure(shared.drop_cnt.get() == 1, DROP_ONCE_MSG);
  ensure(shared.live.get() == 0, LIVE_MSG);
}

#[test]
fn recv_ready_clears_stale_waker() {
  // The refresh hook sends while the old waker is still stored, so the send
  // wakes that clone and the refresh then stores the new one. Completion must
  // clear the stored clone, or a later send and the last sender drop would wake
  // a task that already received its value.
  let shared = Shared::new();
  let (tx, mut rx) = channel::<DropProbe>(4);
  let (old_waker, old_probe) = probe_waker();
  let (new_waker, new_probe) = probe_waker();
  let mut fut = rx.recv();
  ensure(
    matches!(poll_once(Pin::new(&mut fut), &old_waker), Poll::Pending),
    PENDING_MSG,
  );
  let ctx = SendCtx {
    tx: Cell::new(Some(tx.clone())),
    shared: Rc::clone(&shared),
    tag: 7,
  };
  new_probe.clone_hook.set(Some(send_probe));
  new_probe.arg.set(ptr::from_ref(&ctx).cast());
  let val = take_ready(poll_once(Pin::new(&mut fut), &new_waker))
    .flatten()
    .expect(RECV_MSG);
  ensure(val.tag == 7, TAG_MSG);
  ensure(old_probe.wake_cnt.get() == 1, WAKE_ONE_MSG);
  ensure(new_probe.wake_cnt.get() == 0, NO_WAKE_MSG);
  ensure(ctx.tx.take().is_none(), CONSUMED_MSG);
  drop(val);
  drop(fut);

  // Neither a later send nor the last sender drop may wake the cleared waker.
  tx.try_send(DropProbe::new(&shared, 8)).expect(SEND_MSG);
  ensure(new_probe.wake_cnt.get() == 0, NO_WAKE_MSG);
  drop(tx);
  ensure(new_probe.wake_cnt.get() == 0, NO_WAKE_MSG);
  ensure(old_probe.wake_cnt.get() == 1, WAKE_ONE_MSG);
  let val = rx.try_recv().expect(RECV_MSG);
  ensure(val.tag == 8, TAG_MSG);
  drop(val);
  ensure(shared.drop_cnt.get() == 2, DROP_ONCE_MSG);
  ensure(shared.live.get() == 0, LIVE_MSG);

  // A batch receive must clear the refreshed waker the same way.
  let shared = Shared::new();
  let (tx, mut rx) = channel::<DropProbe>(4);
  let (old_waker, old_probe) = probe_waker();
  let (new_waker, new_probe) = probe_waker();
  let mut out = Vec::new();
  let mut fut = rx.recv_many(&mut out, 2);
  ensure(
    matches!(poll_once(Pin::new(&mut fut), &old_waker), Poll::Pending),
    PENDING_MSG,
  );
  let ctx = SendCtx {
    tx: Cell::new(Some(tx.clone())),
    shared: Rc::clone(&shared),
    tag: 9,
  };
  new_probe.clone_hook.set(Some(send_probe));
  new_probe.arg.set(ptr::from_ref(&ctx).cast());
  ensure(
    matches!(poll_once(Pin::new(&mut fut), &new_waker), Poll::Ready(1)),
    LIMIT_MSG,
  );
  ensure(old_probe.wake_cnt.get() == 1, WAKE_ONE_MSG);
  ensure(new_probe.wake_cnt.get() == 0, NO_WAKE_MSG);
  ensure(ctx.tx.take().is_none(), CONSUMED_MSG);
  drop(fut);

  tx.try_send(DropProbe::new(&shared, 10)).expect(SEND_MSG);
  ensure(new_probe.wake_cnt.get() == 0, NO_WAKE_MSG);
  drop(tx);
  ensure(new_probe.wake_cnt.get() == 0, NO_WAKE_MSG);
  ensure(old_probe.wake_cnt.get() == 1, WAKE_ONE_MSG);
  ensure(out.len() == 1 && out[0].tag == 9, TAG_MSG);
  out.clear();
  let val = rx.try_recv().expect(RECV_MSG);
  ensure(val.tag == 10, TAG_MSG);
  drop(val);
  ensure(shared.drop_cnt.get() == 2, DROP_ONCE_MSG);
  ensure(shared.live.get() == 0, LIVE_MSG);
}

// ---------------------------------------------------------------------------
// Unwind safety
// ---------------------------------------------------------------------------

#[cfg(panic = "unwind")]
#[test]
fn wake_panic_on_send_keeps_value() {
  let shared = Shared::new();
  let (tx, mut rx) = channel::<DropProbe>(4);
  let (waker, probe) = probe_waker();
  let mut fut = rx.recv();
  ensure(
    matches!(poll_once(Pin::new(&mut fut), &waker), Poll::Pending),
    PENDING_MSG,
  );
  probe.panic_on_wake.set(true);
  let result = catch_unwind(AssertUnwindSafe(|| tx.try_send(DropProbe::new(&shared, 3))));
  ensure(result.is_err(), EXPECT_PANIC_MSG);
  drop(fut);
  // The value was buffered before the wake, so the panic cannot lose it.
  ensure(rx.len() == 1, LEN_MSG);
  let val = rx.try_recv().expect(RECV_MSG);
  ensure(val.tag == 3, TAG_MSG);
  drop(val);
  ensure(shared.drop_cnt.get() == 1, DROP_ONCE_MSG);
  ensure(shared.live.get() == 0, LIVE_MSG);
}

#[cfg(panic = "unwind")]
#[test]
fn close_wake_panic_is_resumable() {
  let shared = Shared::new();
  let (tx, mut rx) = channel::<DropProbe>(1);
  tx.try_send(DropProbe::new(&shared, 0)).expect(SEND_MSG);
  let mut fut_li = Vec::new();
  let mut waker_li = Vec::new();
  let mut probe_li = Vec::new();
  for tag in 1..4 {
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
  probe_li[0].panic_on_wake.set(true);
  let result = catch_unwind(AssertUnwindSafe(|| rx.close()));
  ensure(result.is_err(), EXPECT_PANIC_MSG);
  // A later close resumes the drain, so no sender is stranded.
  rx.close();
  ensure(rx.is_closed(), CLOSED_MSG);
  for (fut, waker) in fut_li.iter_mut().zip(&waker_li) {
    match poll_once(fut.as_mut(), waker) {
      Poll::Ready(Err(SendError(val))) => drop(val),
      _ => ensure(false, CLOSED_MSG),
    }
  }
  let val = rx.try_recv().expect(RECV_MSG);
  ensure(val.tag == 0, TAG_MSG);
  drop(val);
  ensure(shared.drop_cnt.get() == 4, DROP_ONCE_MSG);
  ensure(shared.live.get() == 0, LIVE_MSG);
}

#[cfg(panic = "unwind")]
#[test]
fn wake_rx_survives_sender_waker_drop_panic() {
  let shared = Shared::new();
  let (tx, mut rx) = channel::<DropProbe>(1);
  tx.try_send(DropProbe::new(&shared, 0)).expect(SEND_MSG);

  // Queue a sender on the full channel, then drain it to grant the baton.
  let (a_waker, _a_probe) = probe_waker();
  let mut fut_a = Box::pin(tx.send(DropProbe::new(&shared, 1)));
  ensure(
    matches!(poll_once(fut_a.as_mut(), &a_waker), Poll::Pending),
    PENDING_MSG,
  );
  let taken = rx.try_recv().expect(RECV_MSG);
  ensure(taken.tag == 0, TAG_MSG);
  drop(taken);

  // The buffer is empty but the granted sender holds the only slot, so a
  // receive waits and stores its waker.
  let (rx_waker, rx_probe) = probe_waker();
  let mut recv_fut = rx.recv();
  ensure(
    matches!(poll_once(Pin::new(&mut recv_fut), &rx_waker), Poll::Pending),
    PENDING_MSG,
  );

  // Polling a second sender clones its waker, and the clone hook cancels the
  // granted sender so the re-check finds a free slot.
  let cancel = CancelCtx {
    fut: Cell::new(Some(fut_a)),
  };
  let (send_waker, send_probe) = probe_waker();
  send_probe.clone_hook.set(Some(cancel_send));
  send_probe.arg.set(ptr::from_ref(&cancel).cast());
  let mut fut_b = pin!(tx.send(DropProbe::new(&shared, 2)));

  // The redundant clone now panics when it drops.
  send_probe.drop_hook.set(Some(panic_drop));
  let polled = catch_unwind(AssertUnwindSafe(|| poll_once(fut_b.as_mut(), &send_waker)));
  ensure(polled.is_err(), EXPECT_PANIC_MSG);

  // The receiver was woken before the panicking waker dropped, and the value
  // reached the buffer exactly once.
  ensure(rx_probe.wake_cnt.get() == 1, WAKE_ONE_MSG);
  send_probe.drop_hook.set(None);
  drop(recv_fut);
  ensure(rx.len() == 1, LEN_MSG);
  let val = rx.try_recv().expect(RECV_MSG);
  ensure(val.tag == 2, TAG_MSG);
  drop(val);
  ensure(shared.drop_cnt.get() == 3, DROP_ONCE_MSG);
  ensure(shared.live.get() == 0, LIVE_MSG);
}

#[cfg(panic = "unwind")]
#[test]
fn recv_wake_panic_drops_popped_value() {
  let shared = Shared::new();
  let (tx, mut rx) = channel::<DropProbe>(2);
  tx.try_send(DropProbe::new(&shared, 10)).expect(SEND_MSG);
  tx.try_send(DropProbe::new(&shared, 11)).expect(SEND_MSG);
  let (waker, probe) = probe_waker();
  let mut fut = pin!(tx.send(DropProbe::new(&shared, 12)));
  ensure(
    matches!(poll_once(fut.as_mut(), &waker), Poll::Pending),
    PENDING_MSG,
  );
  probe.panic_on_wake.set(true);
  let result = catch_unwind(AssertUnwindSafe(|| {
    let _ = rx.try_recv();
  }));
  ensure(result.is_err(), EXPECT_PANIC_MSG);
  // The popped value stayed on the stack frame, so the unwind dropped it once.
  ensure(shared.drop_cnt.get() == 1, DROP_ONCE_MSG);
  probe.panic_on_wake.set(false);
  ensure(
    matches!(poll_once(fut.as_mut(), &waker), Poll::Ready(Ok(()))),
    READY_MSG,
  );
  let val = rx.try_recv().expect(RECV_MSG);
  ensure(val.tag == 11, TAG_MSG);
  drop(val);
  let val = rx.try_recv().expect(RECV_MSG);
  ensure(val.tag == 12, TAG_MSG);
  drop(val);
  ensure(shared.drop_cnt.get() == 3, DROP_ONCE_MSG);
  ensure(shared.live.get() == 0, LIVE_MSG);
}

#[test]
fn receiver_debug_reports_one_consistent_snapshot() {
  let (tx, rx) = channel::<u8>(4);
  tx.try_send(1).expect(SEND_MSG);
  tx.try_send(2).expect(SEND_MSG);
  let text = format!("{rx:?}");
  ensure(
    text.contains("len: 2"),
    "the debug output must report the length",
  );
  ensure(
    text.contains("cap: 4"),
    "the same snapshot must report the capacity",
  );
  drop(tx);
}
