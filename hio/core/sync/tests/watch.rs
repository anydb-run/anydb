//! Tests for `hio_sync::watch` covering coalescing, closure, re-entrancy and Miri safety.

use std::{
  cell::Cell,
  future::Future,
  panic::{AssertUnwindSafe, catch_unwind},
  pin::{Pin, pin},
  rc::Rc,
  task::{Context, Poll, Waker},
};

use hio_sync::{
  Watch, WatchClosed,
  watch::{WatchRx, WatchTx, channel},
};

mod support;

use support::{poll_once, probe_waker};

/// Assertion message when a panic-enabled probe waker did not panic.
#[cfg(panic = "unwind")]
const EXPECT_PANIC_MSG: &str = "the probe waker was expected to panic";

fn poll_noop<F: Future>(fut: Pin<&mut F>) -> Poll<F::Output> {
  fut.poll(&mut Context::from_waker(Waker::noop()))
}

#[test]
fn send_coalesces_updates_and_advances_seen() {
  let (tx, mut rx) = channel(10_u32);
  assert_eq!(*rx.borrow(), 10);
  assert_eq!(rx.has_changed(), Ok(false));

  let (waker, probe) = probe_waker();
  {
    let mut fut = pin!(rx.changed());
    assert_eq!(poll_once(fut.as_mut(), &waker), Poll::Pending);

    tx.send(20).unwrap();
    tx.send(30).unwrap();
    assert_eq!(probe.wake_cnt.get(), 1);
    assert_eq!(poll_once(fut.as_mut(), &waker), Poll::Ready(Ok(())));
  }

  {
    let r = rx.borrow();
    assert_eq!(*r, 30);
    assert!(!r.has_changed());
  }
  assert_eq!(rx.has_changed(), Ok(false));

  tx.send(40).unwrap();
  assert_eq!(rx.has_changed(), Ok(true));
  let r2 = rx.borrow_and_update();
  assert_eq!(*r2, 40);
  assert!(r2.has_changed());
  drop(r2);
  assert_eq!(rx.has_changed(), Ok(false));
}

#[test]
fn send_modify_and_if_modified_skip_unmodified_wakes() {
  let (tx, mut rx) = channel(1_u32);
  let (waker, probe) = probe_waker();
  {
    let mut fut = pin!(rx.changed());
    assert_eq!(poll_once(fut.as_mut(), &waker), Poll::Pending);

    assert_eq!(tx.send_if_modified(|_| false), Ok(false));
    assert_eq!(probe.wake_cnt.get(), 0);
    assert_eq!(poll_once(fut.as_mut(), &waker), Poll::Pending);

    assert_eq!(
      tx.send_if_modified(|v| {
        *v = 7;
        true
      }),
      Ok(true)
    );
    assert_eq!(probe.wake_cnt.get(), 1);
    assert_eq!(poll_once(fut.as_mut(), &waker), Poll::Ready(Ok(())));
  }

  tx.send_modify(|v| *v += 3).unwrap();
  assert_eq!(*rx.borrow_and_update(), 10);
}

#[test]
fn close_delivers_unseen_update_then_closed_error() {
  let (tx, mut rx) = channel(1_u32);
  tx.send(2).unwrap();
  let rx2 = tx.subscribe();
  drop(tx);

  assert_eq!(rx.has_changed(), Ok(true));
  assert_eq!(rx2.has_changed(), Err(WatchClosed));

  assert_eq!(poll_noop(pin!(rx.changed())), Poll::Ready(Ok(())));
  assert_eq!(*rx.borrow(), 2);
  assert_eq!(rx.has_changed(), Err(WatchClosed));
  assert_eq!(poll_noop(pin!(rx.changed())), Poll::Ready(Err(WatchClosed)));
}

#[test]
fn multi_receiver_and_wait_until() {
  let (tx, rx1) = channel("init");
  let mut rx2 = rx1.clone();
  let (w1, probe1) = probe_waker();
  let (w2, probe2) = probe_waker();

  let mut fut1 = pin!(rx1_wait_for(rx1, "ready"));
  assert_eq!(poll_once(fut1.as_mut(), &w1), Poll::Pending);

  let mut ch2 = pin!(rx2.changed());
  assert_eq!(poll_once(ch2.as_mut(), &w2), Poll::Pending);

  tx.send("mid").unwrap();
  assert_eq!(probe1.wake_cnt.get(), 1);
  assert_eq!(probe2.wake_cnt.get(), 1);
  assert_eq!(poll_once(fut1.as_mut(), &w1), Poll::Pending);
  assert_eq!(poll_once(ch2.as_mut(), &w2), Poll::Ready(Ok(())));

  tx.send("ready").unwrap();
  assert_eq!(poll_once(fut1.as_mut(), &w1), Poll::Ready(Ok(())));
}

async fn rx1_wait_for(
  mut rx: WatchRx<&'static str>,
  target: &'static str,
) -> Result<(), WatchClosed> {
  rx.wait_until(|val| *val == target).await
}

#[test]
fn drop_queued_waiter_unlinks_cleanly_and_standalone_watch_works() {
  let watch = Watch::new(0_u64);
  let seen = Cell::new(0_u64);
  let (waker, probe) = probe_waker();

  {
    let mut dropped = pin!(watch.changed(&seen));
    assert_eq!(poll_once(dropped.as_mut(), &waker), Poll::Pending);
  }

  watch.send(5).unwrap();
  assert_eq!(probe.wake_cnt.get(), 0);
  assert_eq!(poll_noop(pin!(watch.changed(&seen))), Poll::Ready(Ok(())));
  assert_eq!(seen.get(), 1);
  assert_eq!(*watch.borrow(), 5);

  watch.close();
  assert_eq!(
    poll_noop(pin!(watch.changed(&seen))),
    Poll::Ready(Err(WatchClosed))
  );
  assert_eq!(watch.send(6), Err(WatchClosed));
}

#[test]
fn drop_old_value_may_inspect_watch_without_borrow_conflict() {
  struct DropInspector {
    watch: Option<Rc<Watch<Option<DropInspector>>>>,
    seen_ver: Rc<Cell<u64>>,
  }
  impl Drop for DropInspector {
    fn drop(&mut self) {
      if let Some(w) = &self.watch {
        self.seen_ver.set(w.version());
      }
    }
  }

  let seen_ver = Rc::new(Cell::new(0));
  let watch = Rc::new(Watch::new(None));
  watch
    .send(Some(DropInspector {
      watch: Some(Rc::clone(&watch)),
      seen_ver: Rc::clone(&seen_ver),
    }))
    .unwrap();
  watch.send(None).unwrap();
  assert_eq!(seen_ver.get(), 2);
}

#[test]
fn cloned_tx_keeps_channel_open_until_last_drop() {
  let (tx1, mut rx) = channel(1_u8);
  let tx2 = tx1.clone();
  drop(tx1);
  assert!(!tx2.is_closed());
  assert_eq!(rx.has_changed(), Ok(false));

  let (waker, probe) = probe_waker();
  let mut fut = pin!(rx.changed());
  assert_eq!(poll_once(fut.as_mut(), &waker), Poll::Pending);
  drop(tx2);
  assert_eq!(probe.wake_cnt.get(), 1);
  assert_eq!(
    poll_once(fut.as_mut(), &waker),
    Poll::Ready(Err(WatchClosed))
  );
}

#[test]
fn reentrant_send_inside_waker_wakes_all_waiters() {
  struct ReentrantCtx {
    tx: WatchTx<u32>,
    fired: Cell<bool>,
  }

  /// # Safety
  /// `arg` points to a live `ReentrantCtx` for the duration of the hook test.
  unsafe fn hook_send(arg: *const ()) {
    // SAFETY: caller keeps `ReentrantCtx` live until probe drops.
    let ctx = unsafe { &*arg.cast::<ReentrantCtx>() };
    if !ctx.fired.replace(true) {
      let _ = ctx.tx.send(2);
    }
  }

  let (tx, mut rx) = channel(0_u32);
  let mut rx2 = tx.subscribe();
  let ctx = Box::new(ReentrantCtx {
    tx: tx.clone(),
    fired: Cell::new(false),
  });
  let (waker1, probe1) = probe_waker();
  probe1.arg.set((&raw const *ctx).cast::<()>());
  probe1.wake_hook.set(Some(hook_send));
  let (waker2, probe2) = probe_waker();

  {
    let mut fut1 = pin!(rx.changed());
    let mut fut2 = pin!(rx2.changed());
    assert_eq!(poll_once(fut1.as_mut(), &waker1), Poll::Pending);
    assert_eq!(poll_once(fut2.as_mut(), &waker2), Poll::Pending);

    tx.send(1).unwrap();
    assert_eq!(probe1.wake_cnt.get(), 1);
    assert_eq!(probe2.wake_cnt.get(), 1);
    assert_eq!(poll_once(fut1.as_mut(), &waker1), Poll::Ready(Ok(())));
    assert_eq!(poll_once(fut2.as_mut(), &waker2), Poll::Ready(Ok(())));
  }
  assert_eq!(*rx2.borrow(), 2);
}

#[cfg(panic = "unwind")]
#[test]
fn panic_in_waker_resets_drain_state_cleanly() {
  let (tx, mut rx) = channel(0_u32);
  let (waker1, probe1) = probe_waker();
  probe1.panic_on_wake.set(true);

  let mut fut1 = pin!(rx.changed());
  assert_eq!(poll_once(fut1.as_mut(), &waker1), Poll::Pending);

  let caught = catch_unwind(AssertUnwindSafe(|| tx.send(1)));
  assert!(caught.is_err(), "{EXPECT_PANIC_MSG}");

  let mut rx2 = tx.subscribe();
  let (waker2, probe2) = probe_waker();
  let mut fut2 = pin!(rx2.changed());
  assert_eq!(poll_once(fut2.as_mut(), &waker2), Poll::Pending);
  tx.send(2).unwrap();
  assert_eq!(probe2.wake_cnt.get(), 1);
  assert_eq!(poll_once(fut2.as_mut(), &waker2), Poll::Ready(Ok(())));
}
