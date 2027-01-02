use core::{
  ptr::{self, NonNull},
  sync::atomic::{AtomicU32, Ordering},
  time::Duration,
};
use std::{
  sync::{Mutex, PoisonError},
  thread::{self, Thread},
  time::Instant,
};

use hio_trait::{IoResult, WaitOutcome};

use crate::pad::CachePad;

const BUCKET_CNT: usize = 64;
const BUCKET_MASK: usize = BUCKET_CNT - 1;

/// Stack-pinned waiter entry queued inside one [`ParkBucket`].
struct WaiterNode {
  thread: Thread,
  woken: bool,
}

/// Raw pointer wrapper allowing a bucket to hold stack-pinned waiter nodes
/// exclusively protected by the bucket mutex.
#[derive(Clone, Copy)]
struct WaiterPtr(NonNull<WaiterNode>);

// SAFETY: Every dereference of `WaiterPtr` occurs while holding the owning
// bucket's `Mutex`, and `WaitGuard` removes the pointer before its stack frame
// returns.
unsafe impl Send for WaiterPtr {}
// SAFETY: `WaiterPtr` is only read and mutated under the bucket's `Mutex`.
unsafe impl Sync for WaiterPtr {}

/// Ensures a stack-pinned waiter node is removed from its bucket on any exit.
struct WaitGuard<'a> {
  bucket: &'a ParkBucket,
  ptr: WaiterPtr,
}

impl Drop for WaitGuard<'_> {
  fn drop(&mut self) {
    let mut guard = self
      .bucket
      .waiters
      .lock()
      .unwrap_or_else(PoisonError::into_inner);
    if let Some(pos) = guard
      .iter()
      .position(|entry| ptr::eq(entry.0.as_ptr(), self.ptr.0.as_ptr()))
    {
      guard.swap_remove(pos);
    }
  }
}

pub(crate) struct ParkBucket {
  waiters: Mutex<Vec<WaiterPtr>>,
}

impl ParkBucket {
  const fn new() -> Self {
    Self {
      waiters: Mutex::new(Vec::new()),
    }
  }

  #[cfg(feature = "test-support")]
  #[doc(hidden)]
  pub(crate) fn waiter_cnt(&self) -> usize {
    self
      .waiters
      .lock()
      .unwrap_or_else(PoisonError::into_inner)
      .len()
  }
}

static BUCKET_TBL: [CachePad<ParkBucket>; BUCKET_CNT] =
  [const { CachePad::new(ParkBucket::new()) }; BUCKET_CNT];

#[inline]
pub(crate) fn bucket_of(atom: &AtomicU32) -> &'static ParkBucket {
  let idx = (ptr::from_ref(atom).addr() >> 2) & BUCKET_MASK;
  &BUCKET_TBL[idx].0
}

pub(crate) fn wait_u32(
  atom: &AtomicU32,
  expected: u32,
  timeout: Option<Duration>,
) -> IoResult<WaitOutcome> {
  let entry = bucket_of(atom);
  let mut node = WaiterNode {
    thread: thread::current(),
    woken: false,
  };
  let ptr = WaiterPtr(NonNull::from(&mut node));
  {
    let mut guard = entry.waiters.lock().unwrap_or_else(PoisonError::into_inner);
    if atom.load(Ordering::Acquire) != expected {
      return Ok(WaitOutcome::ValueMismatch);
    }
    guard.push(ptr);
  }
  let _guard = WaitGuard { bucket: entry, ptr };
  let deadline = timeout.and_then(|dur| Instant::now().checked_add(dur));
  loop {
    match deadline {
      Some(dl) => {
        let now = Instant::now();
        if now < dl {
          thread::park_timeout(dl - now);
        }
      }
      None => thread::park(),
    }
    let guard = entry.waiters.lock().unwrap_or_else(PoisonError::into_inner);
    // SAFETY: `node` outlives `_guard` on this stack frame, and `entry.waiters`
    // serializes all reads and writes to `node.woken`.
    let woken = unsafe { (*ptr.0.as_ptr()).woken };
    drop(guard);
    if woken {
      return Ok(WaitOutcome::Woken);
    }
    if deadline.is_some_and(|dl| Instant::now() >= dl) {
      return Ok(WaitOutcome::TimedOut);
    }
  }
}

/// Wakes every waiter parked in `atom`'s bucket without a fallible wrapper.
pub(crate) fn wake_bucket(atom: &AtomicU32) {
  let entry = bucket_of(atom);
  let mut guard = entry.waiters.lock().unwrap_or_else(PoisonError::into_inner);
  for ptr in guard.drain(..) {
    // SAFETY: `ptr` remains valid while stored in `entry.waiters` because its
    // stack frame removes it under the same mutex before returning.
    unsafe {
      (*ptr.0.as_ptr()).woken = true;
      (*ptr.0.as_ptr()).thread.unpark();
    }
  }
}

pub(crate) fn wake_one(atom: &AtomicU32) -> IoResult<()> {
  // Unrelated addresses share a bucket, so a lone permit could wake a waiter
  // that is not parked on `atom` and strand the target; wake the whole bucket
  // and let peers recheck their own word and re-park.
  wake_all(atom)
}

pub(crate) fn wake_all(atom: &AtomicU32) -> IoResult<()> {
  wake_bucket(atom);
  Ok(())
}
