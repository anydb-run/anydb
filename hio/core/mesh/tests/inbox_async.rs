//! Async wakeup and owned channel tests for `MpscInbox`, `MpscPush` and `inbox_channel`.

use core::{
  cell::Cell,
  pin::pin,
  sync::atomic::{AtomicBool, AtomicUsize, Ordering},
  task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
};
use std::{sync::Arc, thread};

use hio_mesh::{InboxRx, InboxTx, MpscInbox, MpscPush, MpscRecv, inbox_channel};

fn need_send<T: Send>() {}
fn need_sync<T: Sync>() {}

#[derive(Default)]
struct FlagWake(AtomicBool, AtomicUsize);

fn flag_waker(state: &Arc<FlagWake>) -> Waker {
  unsafe fn clone_w(ptr: *const ()) -> RawWaker {
    // SAFETY: `ptr` comes from `Arc::into_raw` and remains live for the waker lifetime.
    unsafe { Arc::increment_strong_count(ptr.cast::<FlagWake>()) };
    RawWaker::new(ptr, &VTABLE)
  }
  unsafe fn wake_w(ptr: *const ()) {
    // SAFETY: consumes one strong Arc count created when constructing this waker.
    let s = unsafe { Arc::from_raw(ptr.cast::<FlagWake>()) };
    s.0.store(true, Ordering::Release);
    s.1.fetch_add(1, Ordering::AcqRel);
  }
  unsafe fn wake_ref_w(ptr: *const ()) {
    // SAFETY: shared reference to live Arc while waker is alive.
    let s = unsafe { &*ptr.cast::<FlagWake>() };
    s.0.store(true, Ordering::Release);
    s.1.fetch_add(1, Ordering::AcqRel);
  }
  unsafe fn drop_w(ptr: *const ()) {
    // SAFETY: consumes one strong Arc count on waker drop.
    unsafe { drop(Arc::from_raw(ptr.cast::<FlagWake>())) };
  }
  static VTABLE: RawWakerVTable = RawWakerVTable::new(clone_w, wake_w, wake_ref_w, drop_w);
  let raw = RawWaker::new(Arc::into_raw(Arc::clone(state)).cast::<()>(), &VTABLE);
  // SAFETY: vtable honors RawWaker ownership rules.
  unsafe { Waker::from_raw(raw) }
}

#[test]
fn trait_bounds_hold() {
  need_sync::<MpscPush<'_, u64>>();
  need_send::<MpscRecv<'_, u64>>();
  need_send::<InboxTx<u64>>();
  need_sync::<InboxTx<u64>>();
  need_send::<InboxRx<u64>>();
}

#[test]
fn inbox_recv_async_and_drain_async_single_and_cancel() {
  let mut inbox = MpscInbox::<u32>::new();
  let (push, mut rx) = inbox.split();
  let state = Arc::new(FlagWake::default());
  let waker = flag_waker(&state);
  let mut cx = Context::from_waker(&waker);

  push.push(1);
  assert_eq!(pin!(rx.recv_async()).poll(&mut cx), Poll::Ready(1));
  assert_eq!(state.1.load(Ordering::Acquire), 0);

  {
    let mut fut = pin!(rx.recv_async());
    assert_eq!(fut.as_mut().poll(&mut cx), Poll::Pending);
    push.push(2);
    assert!(state.0.swap(false, Ordering::AcqRel));
    assert_eq!(fut.as_mut().poll(&mut cx), Poll::Ready(2));
  }

  // Cancel while armed leaves no dangling waker and recovers cleanly.
  {
    let mut fut = pin!(rx.recv_async());
    assert_eq!(fut.as_mut().poll(&mut cx), Poll::Pending);
  }
  push.push(3);
  push.push(4);
  assert!(!state.0.load(Ordering::Acquire));

  let mut out = Vec::new();
  let cnt = match pin!(rx.drain_async(4, |v| out.push(v))).poll(&mut cx) {
    Poll::Ready(n) => n,
    Poll::Pending => panic!("prepopulated inbox must resolve immediately"),
  };
  assert_eq!(cnt, 2);
  assert_eq!(out, [3, 4]);
}

#[test]
fn cancel_then_register_wakes_the_new_receiver_once() {
  let mut inbox = MpscInbox::<u32>::new();
  let (push, mut rx) = inbox.split();
  let a_state = Arc::new(FlagWake::default());
  let a_waker = flag_waker(&a_state);
  let mut a_cx = Context::from_waker(&a_waker);
  {
    let mut first = pin!(rx.recv_async());
    assert_eq!(first.as_mut().poll(&mut a_cx), Poll::Pending);
  }

  let b_state = Arc::new(FlagWake::default());
  let b_waker = flag_waker(&b_state);
  let mut b_cx = Context::from_waker(&b_waker);
  let mut second = pin!(rx.recv_async());
  assert_eq!(second.as_mut().poll(&mut b_cx), Poll::Pending);

  thread::scope(|scope| {
    scope.spawn(move || push.push(7));
  });

  assert_eq!(b_state.1.load(Ordering::Acquire), 1);
  assert_eq!(a_state.1.load(Ordering::Acquire), 0);
  assert_eq!(second.as_mut().poll(&mut b_cx), Poll::Ready(7));
  assert_eq!(b_state.1.load(Ordering::Acquire), 1);
}

#[test]
fn inbox_async_cross_thread_sync_push() {
  let mut inbox = MpscInbox::<usize>::new();
  let (push, mut rx) = inbox.split();
  let push_ref = &push;
  let state = Arc::new(FlagWake::default());
  let waker = flag_waker(&state);
  let mut cx = Context::from_waker(&waker);

  #[cfg(miri)]
  const MSG_CNT: usize = 32;
  #[cfg(not(miri))]
  const MSG_CNT: usize = 1024;

  let sum = Cell::new(0usize);
  let received = Cell::new(0usize);
  thread::scope(|s| {
    s.spawn(move || {
      for i in 1..=MSG_CNT {
        push_ref.push(i);
      }
    });

    while received.get() < MSG_CNT {
      let rem = MSG_CNT - received.get();
      let mut fut = pin!(rx.drain_async(rem, |v| {
        sum.set(sum.get() + v);
        received.set(received.get() + 1);
      }));
      loop {
        if fut.as_mut().poll(&mut cx).is_ready() {
          break;
        }
        thread::yield_now();
      }
    }
  });
  assert_eq!(sum.get(), MSG_CNT * (MSG_CNT + 1) / 2);
}

#[test]
fn owned_inbox_channel_close_and_drain() {
  let (tx, mut rx) = inbox_channel::<usize>();
  let state = Arc::new(FlagWake::default());
  let waker = flag_waker(&state);
  let mut cx = Context::from_waker(&waker);

  let tx2 = tx.clone();
  tx.send(10).unwrap();
  tx2.send(20).unwrap();

  {
    let mut fut = pin!(rx.recv());
    assert_eq!(fut.as_mut().poll(&mut cx), Poll::Ready(Some(10)));
  }

  drop(tx);
  assert!(!rx.is_closed());
  assert_eq!(pin!(rx.recv()).poll(&mut cx), Poll::Ready(Some(20)));

  {
    let mut wait_close = pin!(rx.recv());
    assert_eq!(wait_close.as_mut().poll(&mut cx), Poll::Pending);
    drop(tx2);
    assert!(state.0.swap(false, Ordering::AcqRel));
    assert_eq!(wait_close.as_mut().poll(&mut cx), Poll::Ready(None));
  }
  assert!(rx.is_closed());

  // Dropping receiver notifies producers cleanly.
  let (tx3, rx3) = inbox_channel::<usize>();
  assert!(!tx3.is_closed());
  drop(rx3);
  assert!(tx3.is_closed());
  assert_eq!(tx3.send(99), Err(99));
}

#[test]
fn owned_inbox_channel_multithreaded_close() {
  let (tx, mut rx) = inbox_channel::<usize>();
  let state = Arc::new(FlagWake::default());
  let waker = flag_waker(&state);
  let mut cx = Context::from_waker(&waker);

  #[cfg(miri)]
  const PER_TX: usize = 16;
  #[cfg(not(miri))]
  const PER_TX: usize = 256;

  let mut total = 0usize;
  thread::scope(|s| {
    for t in 0..2 {
      let ttx = tx.clone();
      s.spawn(move || {
        for i in 0..PER_TX {
          ttx.send(t * 1000 + i).unwrap();
        }
      });
    }
    drop(tx);

    loop {
      let mut fut = pin!(rx.recv());
      match fut.as_mut().poll(&mut cx) {
        Poll::Ready(Some(v)) => total += v + 1,
        Poll::Ready(None) => break,
        Poll::Pending => thread::yield_now(),
      }
    }
  });
  let expected: usize = (0..2)
    .flat_map(|t| (0..PER_TX).map(move |i| t * 1000 + i + 1))
    .sum();
  assert_eq!(total, expected);
}
