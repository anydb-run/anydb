//! Reference accounting of the cross-thread root waker under a real thread.

#![cfg(feature = "std")]
#![expect(
  clippy::disallowed_types,
  reason = "cross-thread root waker test tracks invocations across threads"
)]

use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::{
  sync::{Arc, Mutex},
  task::Waker,
  thread,
};

use hio_exec::__test_exec::TestRootWake as RootWake;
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
  assert_ne!(root.escaped(), 0);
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
  let cnt = RootWake::reclaim_threshold();
  let mut waker_li = Vec::with_capacity(cnt);
  for _ in 0..cnt {
    waker_li.push(root.waker());
  }
  assert_eq!(root.local_cnt(), cnt as u32);
  assert_eq!(root.escaped(), 0);
  thread::spawn(move || drop(waker_li)).join().unwrap();
  assert_eq!(root.escaped(), cnt as u32);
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
  let go = Arc::new(AtomicUsize::new(0));
  let done = Arc::new(AtomicUsize::new(0));
  let stop = Arc::new(AtomicBool::new(false));
  let worker = {
    let go = Arc::clone(&go);
    let done = Arc::clone(&done);
    let stop = Arc::clone(&stop);
    thread::spawn(move || {
      let mut seen = 0_usize;
      while !stop.load(Ordering::Acquire) {
        let cur = go.load(Ordering::Acquire);
        if cur > seen {
          seen = cur;
          waker.wake_by_ref();
          done.store(seen, Ordering::Release);
        } else {
          thread::yield_now();
        }
      }
    })
  };
  for round in 1..=SET_WAKE_ROUND {
    let _ = root.take_woken();
    let cnt = Arc::new(AtomicUsize::new(0));
    root.set_wake(WakeCount(Arc::clone(&cnt)));
    go.store(round, Ordering::Release);
    while done.load(Ordering::Acquire) < round {
      thread::yield_now();
    }
    assert!(
      cnt.load(Ordering::Acquire) > 0,
      "round {round}: the fresh hook missed a remote wake"
    );
  }
  stop.store(true, Ordering::Release);
  worker.join().expect("wake worker");
  root.close();
}
