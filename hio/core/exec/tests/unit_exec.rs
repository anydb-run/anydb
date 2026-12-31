//! Reference accounting of the cross-thread root waker under a real thread.

#![cfg(feature = "std")]
#![expect(
  clippy::disallowed_types,
  reason = "cross-thread root waker test tracks invocations across threads"
)]

use core::sync::atomic::{AtomicUsize, Ordering};
use std::{
  sync::{Arc, Mutex, mpsc},
  task::Waker,
  thread,
};

use hio_exec::__test_exec::{
  __CLOSED_BIT as CLOSED_BIT, __ESCAPE_RECLAIM_THRESHOLD as ESCAPE_RECLAIM_THRESHOLD,
  TestRootWake as RootWake,
};
use hio_trait::{IoResult, RemoteWake};

/// Wake source that only reports success, so a test never blocks on a loop.
#[derive(Clone)]
struct CountingWake;

impl RemoteWake for CountingWake {
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }
}

/// Wake source counting how often the loop hook was signalled.
#[derive(Clone)]
struct WakeCount(Arc<AtomicUsize>);

impl RemoteWake for WakeCount {
  fn wake(&self) -> IoResult<()> {
    self.0.fetch_add(1, Ordering::AcqRel);
    Ok(())
  }
}

/// Wake hook that owns one root waker and drops it when the hook drops.
struct WakerHook {
  /// Waker released together with the hook payload.
  waker: Mutex<Option<Waker>>,
}

impl Clone for WakerHook {
  fn clone(&self) -> Self {
    let waker = self
      .waker
      .lock()
      .unwrap_or_else(|poison| poison.into_inner())
      .clone();
    Self {
      waker: Mutex::new(waker),
    }
  }
}

impl RemoteWake for WakerHook {
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }
}

/// A hook destructor dropping a local waker must release a local count.
#[test]
fn close_drops_hook_waker_while_still_open() {
  let root = RootWake::new(CountingWake);
  let waker = root.waker();
  assert_eq!(root.local_cnt(), 1);
  root.set_wake(WakerHook {
    waker: Mutex::new(Some(waker)),
  });
  root.close();
  assert_eq!(root.local_cnt(), 0);
  assert_eq!(root.escaped(), CLOSED_BIT);
}

/// A local waker released on another thread after the owner handle is gone
/// must find the converted strong count and free the signal exactly once.
#[test]
#[expect(
  clippy::disallowed_methods,
  reason = "the test releases a waker on a real thread to exercise the cross-core path"
)]
fn late_foreign_wake_and_drop_after_close() {
  let root = RootWake::new(CountingWake);
  let waker = root.waker();
  root.close();
  drop(root);
  thread::spawn(move || {
    waker.wake_by_ref();
    drop(waker);
  })
  .join()
  .unwrap();
}

/// Local increments must drain the foreign releases.
#[test]
#[expect(
  clippy::disallowed_methods,
  reason = "the test drops the waker list on a real thread to exercise the cross-core path"
)]
fn local_increment_drains_escaped_count() {
  let root = RootWake::new(CountingWake);
  let cnt = ESCAPE_RECLAIM_THRESHOLD as usize;
  let mut waker_li = Vec::with_capacity(cnt);
  for _ in 0..cnt {
    waker_li.push(root.waker());
  }
  assert_eq!(root.local_cnt(), ESCAPE_RECLAIM_THRESHOLD);
  assert_eq!(root.escaped(), 0);
  thread::spawn(move || drop(waker_li)).join().unwrap();
  assert_eq!(root.local_cnt(), ESCAPE_RECLAIM_THRESHOLD);
  assert_eq!(root.escaped(), ESCAPE_RECLAIM_THRESHOLD);
  let waker = root.waker();
  assert_eq!(root.local_cnt(), 1);
  assert_eq!(root.escaped(), 0);
  drop(waker);
  assert_eq!(root.local_cnt(), 0);
}

const SET_WAKE_ROUND: usize = if cfg!(miri) { 8 } else { 1_024 };

/// A foreign wake racing `RootWake::set_wake` must reach the fresh hook.
#[test]
#[expect(
  clippy::disallowed_methods,
  reason = "the test raises wakes on a real thread to exercise the cross-core path"
)]
fn concurrent_remote_wake_reaches_fresh_hook() {
  let root = RootWake::new(CountingWake);
  let waker = root.waker();
  let (go_tx, go_rx) = mpsc::channel::<()>();
  let (done_tx, done_rx) = mpsc::channel::<()>();
  let worker = thread::spawn(move || {
    while go_rx.recv().is_ok() {
      waker.wake_by_ref();
      let _ = done_tx.send(());
    }
  });
  for round in 0..SET_WAKE_ROUND {
    let _ = root.take_woken();
    let cnt = Arc::new(AtomicUsize::new(0));
    go_tx.send(()).expect("worker stays alive");
    root.set_wake(WakeCount(Arc::clone(&cnt)));
    done_rx.recv().expect("worker reports the wake");
    assert!(
      cnt.load(Ordering::Acquire) > 0,
      "round {round}: the fresh hook missed a remote wake"
    );
  }
  drop(go_tx);
  worker.join().expect("wake worker");
  root.close();
}
