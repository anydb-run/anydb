//! Reference accounting of the cross-thread root waker under a real thread.

#![cfg(feature = "std")]
#![expect(
  clippy::disallowed_types,
  reason = "cross-thread root waker test tracks invocations across threads"
)]

use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::{task::Waker, thread};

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
#[derive(Clone, Copy)]
struct WakeCount(&'static AtomicUsize);

impl RemoteWake for WakeCount {
  fn wake(&self) -> IoResult<()> {
    self.0.fetch_add(1, Ordering::AcqRel);
    Ok(())
  }
}

/// Wake hook that owns one root waker and drops it when the hook drops.
#[derive(Clone)]
struct WakerHook(Waker);

impl RemoteWake for WakerHook {
  fn wake(&self) -> IoResult<()> {
    self.0.wake_by_ref();
    Ok(())
  }
}

/// A hook destructor dropping a local waker must release a local count.
#[test]
fn close_drops_hook_waker_while_still_open() {
  let root = RootWake::new(CountingWake);
  let waker = root.waker();
  assert_eq!(root.local_cnt(), 1);
  root.set_wake(WakerHook(waker));
  root.close();
  assert_eq!(root.local_cnt(), 0);
  assert_ne!(root.escaped(), 0);
}

/// A local waker released on another thread after the owner handle is gone
/// must find the converted strong count and free the signal exactly once.
#[test]
fn late_foreign_wake_and_drop_after_close() {
  let root = RootWake::new(CountingWake);
  let waker = root.waker();
  assert_eq!(root.local_cnt(), 1);
  root.close();
  assert_ne!(root.escaped(), 0);
  drop(root);
  thread::scope(|scope| {
    scope.spawn(|| {
      waker.wake_by_ref();
      drop(waker);
    });
  });
}

/// Local increments must drain the foreign releases.
#[test]
fn local_increment_drains_escaped_count() {
  let root = RootWake::new(CountingWake);
  let cnt = RootWake::reclaim_threshold();
  let mut waker_li = Vec::with_capacity(cnt);
  for _ in 0..cnt {
    waker_li.push(root.waker());
  }
  assert_eq!(root.local_cnt(), cnt as u32);
  assert_eq!(root.escaped(), 0);
  thread::scope(|scope| {
    scope.spawn(|| drop(waker_li));
  });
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
fn concurrent_remote_wake_reaches_fresh_hook() {
  static WAKE_CNT: AtomicUsize = AtomicUsize::new(0);
  let root = RootWake::new(CountingWake);
  let waker = root.waker();
  let go = AtomicUsize::new(0);
  let done = AtomicUsize::new(0);
  let stop = AtomicBool::new(false);
  thread::scope(|scope| {
    let worker = scope.spawn(|| {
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
    });
    for round in 1..=SET_WAKE_ROUND {
      let _ = root.take_woken();
      WAKE_CNT.store(0, Ordering::Release);
      root.set_wake(WakeCount(&WAKE_CNT));
      go.store(round, Ordering::Release);
      while done.load(Ordering::Acquire) < round {
        thread::yield_now();
      }
      assert!(
        WAKE_CNT.load(Ordering::Acquire) > 0,
        "round {round}: the fresh hook missed a remote wake"
      );
    }
    stop.store(true, Ordering::Release);
    worker.join().expect("wake worker");
  });
  root.close();
}
