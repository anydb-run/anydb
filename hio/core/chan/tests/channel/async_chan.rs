//! Tests for stack-pinned async endpoints, blocking<->async interop, timer racing, and cancel safety.

use core::{
  future::{Future, poll_fn},
  pin::pin,
  sync::atomic::{AtomicUsize, Ordering},
};
use std::{
  panic::{AssertUnwindSafe, catch_unwind},
  sync::Arc,
  task::{Context, Poll, Wake, Waker},
  thread,
};

use hio_chan::{
  SendTimeoutErr, mpmc, mpsc, spsc,
  stream::{AsyncSink, AsyncStream},
};

use crate::support::block_on;

#[test]
fn hybrid_async_blocking_conversion_and_timer_payload_recovery() {
  // Blocking sender <-> Async receiver.
  let (tx, mut arx) = mpsc::bounded_block_async::<usize>(8);
  let total = if cfg!(miri) { 40usize } else { 400usize };
  let sum = thread::scope(|scope| {
    let prod = scope.spawn(move || {
      for i in 0..total {
        tx.send(i).expect("blocking send");
      }
    });
    let acc = block_on(async {
      let mut acc = 0usize;
      while let Ok(v) = arx.recv().await {
        acc += v;
      }
      acc
    });
    prod.join().expect("prod join");
    acc
  });
  assert_eq!(sum, (0..total).sum());

  // AsyncTx <-> Rx conversion preserving refcounts.
  let (atx, brx) = spsc::bounded_async_block::<usize>(2);
  let btx = atx.into_blocking();
  btx.send(11).expect("converted send");
  let arx2 = brx.into_async();
  assert_eq!(arx2.try_recv().expect("converted recv"), 11);
  let mut atx2 = btx.into_async();

  // Fill bounded(2) and test `send_with_timer` payload recovery when timer expires immediately.
  atx2.try_send(1).expect("fill 1");
  atx2.try_send(2).expect("fill 2");
  let err =
    block_on(atx2.send_with_timer(99, async {})).expect_err("ready timer must time out full send");
  assert_eq!(err, SendTimeoutErr::Timeout(99));
  assert_eq!(err.into_inner(), 99);
}

#[test]
fn async_stream_sink_and_cancellation_storm_no_deadlock() {
  let (mut atx, mut arx) = spsc::bounded_async::<usize>(4);
  let nw = Waker::noop();
  let mut cx = Context::from_waker(nw);
  let mut sink = pin!(AsyncSink::new(&mut atx));
  let mut stream = pin!(AsyncStream::new(&mut arx));

  assert_eq!(
    sink.as_mut().poll_send(Some(42), &mut cx),
    Poll::Ready(Ok(()))
  );
  assert_eq!(stream.as_mut().poll_next(&mut cx), Poll::Ready(Some(42)));

  // Drop armed futures mid-flight under MPMC contention to verify O(1) unlink + baton pass.
  let (mtx, mrx) = mpmc::bounded_async::<usize>(2);
  let done = Arc::new(AtomicUsize::new(0));
  let iter_cnt = if cfg!(miri) { 12usize } else { 100usize };

  let mut sum = 0usize;
  let mut got = 0usize;
  thread::scope(|scope| {
    let tx = mtx.clone();
    let t1 = scope.spawn(move || {
      let nw = Waker::noop();
      let mut cx = Context::from_waker(nw);
      for i in 0..iter_cnt {
        // Every third attempt parks once and immediately drops/cancels.
        if i % 3 == 0 {
          let pending = {
            let mut f = pin!(tx.send(i + 1));
            f.as_mut().poll(&mut cx).is_pending()
          };
          if pending {
            let _ = block_on(tx.send(i + 1));
          }
        } else {
          block_on(tx.send(i + 1)).expect("mpmc send");
        }
      }
    });

    block_on(async {
      while got < iter_cnt {
        let early = {
          let mut cancel_poll = pin!(mrx.recv());
          let nw = Waker::noop();
          let mut ncx = Context::from_waker(nw);
          cancel_poll.as_mut().poll(&mut ncx)
        };
        if let Poll::Ready(Ok(v)) = early {
          sum += v;
          got += 1;
          done.fetch_add(1, Ordering::Relaxed);
          continue;
        }

        let fut = mrx.recv();
        let mut fut_pin = pin!(fut);
        let res = poll_fn(|cx| fut_pin.as_mut().poll(cx)).await;
        if let Ok(v) = res {
          sum += v;
          got += 1;
          done.fetch_add(1, Ordering::Relaxed);
        }
      }
    });
    t1.join().expect("prod");
  });
  assert_eq!(done.load(Ordering::Relaxed), iter_cnt);
  assert_eq!(sum, (1..=iter_cnt).sum());
}

#[test]
fn completed_recv_fut_rejects_repoll_without_consuming_another_item() {
  let (mut tx, mut rx) = spsc::unbounded_async::<u32>();
  block_on(tx.send(1)).expect("send 1");
  block_on(tx.send(2)).expect("send 2");

  let payload = {
    let mut fut = pin!(rx.recv());
    let nw = Waker::noop();
    let mut cx = Context::from_waker(nw);
    assert_eq!(fut.as_mut().poll(&mut cx), Poll::Ready(Ok(1)));

    catch_unwind(AssertUnwindSafe(|| fut.as_mut().poll(&mut cx)))
      .expect_err("repolling a completed RecvFut must panic")
  };
  let msg = payload
    .downcast_ref::<&str>()
    .copied()
    .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
    .unwrap_or_default();
  assert!(msg.contains("RecvFut polled after completion"), "{msg}");

  // The second message must still be queued for the caller.
  assert_eq!(rx.try_recv(), Ok(2));
}

/// A timed-out sender whose node was already woken must hand the baton to the
/// next parked sender instead of swallowing it.
///
/// The timer frees the last slot between the send poll and the timeout, so the
/// consumer wakes this future and the timeout path then takes its payload back.
/// The woken node still owes the baton to the sender parked behind it.
#[test]
fn timed_out_send_relays_the_wake_baton() {
  struct CountWake(AtomicUsize);
  impl Wake for CountWake {
    fn wake(self: Arc<Self>) {
      self.0.fetch_add(1, Ordering::Relaxed);
    }

    fn wake_by_ref(self: &Arc<Self>) {
      self.0.fetch_add(1, Ordering::Relaxed);
    }
  }

  let (tx, rx) = mpmc::bounded_async::<u8>(1);
  tx.try_send(0).expect("fill the ring");
  let woke = Arc::new(CountWake(AtomicUsize::new(0)));
  let waker = Waker::from(Arc::clone(&woke));
  let mut cx = Context::from_waker(&waker);

  // The timer parks once, then frees the slot and expires inside the timeout
  // poll that follows the send poll.
  let mut stage = 0_u8;
  // Borrow the receiver: moving it in would drop the only handle when the
  // timeout future ends and close the sender under the parked test.
  let rx_ref = &rx;
  let timer = poll_fn(move |_| {
    if stage == 0 {
      stage = 1;
      return Poll::Pending;
    }
    let _ = rx_ref.try_recv().expect("the filled item is still queued");
    Poll::Ready(())
  });

  let mut timed_out = pin!(tx.send_with_timer(1, timer));
  assert!(timed_out.as_mut().poll(&mut cx).is_pending());
  let mut parked = pin!(tx.send(2));
  assert!(parked.as_mut().poll(&mut cx).is_pending());

  woke.0.store(0, Ordering::Relaxed);
  assert!(matches!(
    timed_out.as_mut().poll(&mut cx),
    Poll::Ready(Err(SendTimeoutErr::Timeout(1)))
  ));
  assert_eq!(
    woke.0.load(Ordering::Relaxed),
    2,
    "the timed-out sender must relay its baton to the parked sender"
  );
  match parked.as_mut().poll(&mut cx) {
    Poll::Ready(Ok(())) => {}
    Poll::Ready(Err(_)) => panic!("the parked sender saw a closed channel"),
    Poll::Pending => panic!("the parked sender was not woken for the free slot"),
  }
}

#[test]
fn send_with_timer_multi_poll_timeout_closed_and_repoll_panic() {
  let (mut tx, rx) = spsc::bounded_async::<String>(1);
  tx.try_send("head".to_owned()).expect("fill ring");

  let nw = Waker::noop();
  let mut cx = Context::from_waker(nw);
  let mut ticks = 0_u8;
  let timer = poll_fn(move |_| {
    ticks += 1;
    if ticks < 3 {
      Poll::Pending
    } else {
      Poll::Ready(())
    }
  });

  // Pending across multiple polls recovers the exact payload once timer fires,
  // and repolling the completed future panics explicitly instead of hitting UB.
  let payload = {
    let mut fut = pin!(tx.send_with_timer("timed".to_owned(), timer));
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    assert_eq!(
      fut.as_mut().poll(&mut cx),
      Poll::Ready(Err(SendTimeoutErr::Timeout("timed".to_owned())))
    );
    catch_unwind(AssertUnwindSafe(|| fut.as_mut().poll(&mut cx)))
      .expect_err("repolling a completed SendTimeoutFut must panic")
  };
  let msg = payload
    .downcast_ref::<&str>()
    .copied()
    .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
    .unwrap_or_default();
  assert!(
    msg.contains("SendTimeoutFut polled after completion"),
    "{msg}"
  );

  // Freeing a slot while a timed send is pending completes `Ok(())`.
  let mut never = poll_fn(|_| Poll::<()>::Pending);
  {
    let mut fut = pin!(tx.send_with_timer("delivered".to_owned(), &mut never));
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    assert_eq!(rx.try_recv().as_deref(), Ok("head"));
    assert_eq!(fut.as_mut().poll(&mut cx), Poll::Ready(Ok(())));
  }
  assert_eq!(rx.try_recv().as_deref(), Ok("delivered"));

  // Dropping the receiver while a timed send is pending returns `Closed(item)`.
  tx.try_send("fill".to_owned()).expect("refill ring");
  let mut fut = pin!(tx.send_with_timer("closed".to_owned(), never));
  assert!(fut.as_mut().poll(&mut cx).is_pending());
  drop(rx);
  assert_eq!(
    fut.as_mut().poll(&mut cx),
    Poll::Ready(Err(SendTimeoutErr::Closed("closed".to_owned())))
  );
}
