//! Reference accounting of the cross-thread root waker under a real thread.

#![cfg(feature = "std")]

use std::{mem, task::Waker, thread};

use hio_exec::__test_exec::TestRootWake as RootWake;
use hio_queue::SpinMutex;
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
struct WakeCount(&'static SpinMutex<usize>);

impl RemoteWake for WakeCount {
  fn wake(&self) -> IoResult<()> {
    *self.0.lock() += 1;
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
  let batch = if cfg!(miri) { 4 } else { 16_384 };
  let max_waker = if cfg!(miri) { 256 } else { 1 << 22 };
  let mut created = 0_usize;
  let mut drained = false;
  let mut waker_li = Vec::with_capacity(batch);

  while created < max_waker {
    for _ in 0..batch {
      waker_li.push(root.waker());
      created += 1;
      if root.escaped() == 0 && created > batch {
        drained = true;
        break;
      }
    }
    if drained {
      break;
    }
    let dropped_batch = mem::take(&mut waker_li);
    thread::scope(|scope| {
      scope.spawn(|| drop(dropped_batch));
    });
    assert_ne!(root.escaped(), 0);
  }

  assert!(
    drained,
    "repeated local increments must drain escaped releases"
  );
  assert_eq!(root.escaped(), 0);
  assert_eq!(root.local_cnt() as usize, waker_li.len());
  drop(waker_li);
  assert_eq!(root.local_cnt(), 0);
}

const SET_WAKE_ROUND: usize = if cfg!(miri) { 8 } else { 1_024 };

/// A foreign wake racing `RootWake::set_wake` must reach the fresh hook.
#[test]
fn concurrent_remote_wake_reaches_fresh_hook() -> Result<(), &'static str> {
  static WAKE_CNT: SpinMutex<usize> = SpinMutex::new(0);
  let root = RootWake::new(CountingWake);
  let waker = root.waker();
  let go = SpinMutex::new(0_usize);
  let done = SpinMutex::new(0_usize);
  let stop = SpinMutex::new(false);
  thread::scope(|scope| -> Result<(), &'static str> {
    let worker = scope.spawn(|| {
      let mut seen = 0_usize;
      while !*stop.lock() {
        let cur = *go.lock();
        if cur > seen {
          seen = cur;
          waker.wake_by_ref();
          *done.lock() = seen;
        } else {
          thread::yield_now();
        }
      }
    });
    for round in 1..=SET_WAKE_ROUND {
      let _ = root.take_woken();
      *WAKE_CNT.lock() = 0;
      root.set_wake(WakeCount(&WAKE_CNT));
      *go.lock() = round;
      while *done.lock() < round {
        thread::yield_now();
      }
      assert!(
        *WAKE_CNT.lock() > 0,
        "round {round}: the fresh hook missed a remote wake"
      );
    }
    *stop.lock() = true;
    worker.join().map_err(|_| "wake worker panicked")?;
    Ok(())
  })?;
  root.close();
  Ok(())
}
