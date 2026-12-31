//! Bucket-collision and boundary-timeout tests for the fallback parker.

#![cfg(all(
  feature = "std",
  any(
    miri,
    target_os = "macos",
    not(any(target_os = "linux", target_os = "windows"))
  )
))]

use core::{
  sync::atomic::{AtomicU32, Ordering},
  time::Duration,
};
use std::{thread, time::Instant};

use hio_queue::__test_fallback::{bucket_id, wait_u32, waiter_cnt, wake_all, wake_one};
use hio_trait::WaitOutcome;

/// Two atoms exactly 256 bytes apart hash onto the same fallback bucket.
#[repr(C)]
struct BucketPair {
  decoy: AtomicU32,
  _pad: [u8; 252],
  target: AtomicU32,
}

static PAIR: BucketPair = BucketPair {
  decoy: AtomicU32::new(0),
  _pad: [0; 252],
  target: AtomicU32::new(0),
};

fn wait_registered(atom: &AtomicU32, cnt: usize) {
  for _ in 0..1_000_000 {
    if waiter_cnt(atom) == cnt {
      return;
    }
    thread::yield_now();
  }
  panic!("waiters did not reach {cnt}");
}

fn wait_flag(flag: &AtomicU32, timeout: Duration) -> bool {
  let start = Instant::now();
  loop {
    if flag.load(Ordering::Acquire) != 0 {
      return true;
    }
    if start.elapsed() >= timeout {
      return false;
    }
    thread::yield_now();
  }
}

#[test]
fn wake_one_wakes_target_across_bucket_collision() {
  let decoy = &PAIR.decoy;
  let target = &PAIR.target;
  assert_eq!(
    bucket_id(decoy),
    bucket_id(target),
    "atoms must share a bucket"
  );
  let round_cnt = if cfg!(miri) { 4 } else { 16 };

  for _ in 0..round_cnt {
    decoy.store(0, Ordering::Release);
    target.store(0, Ordering::Release);
    let done = AtomicU32::new(0);
    thread::scope(|scope| {
      let decoy_thread = scope.spawn(|| {
        let _ = wait_u32(decoy, 0, None);
      });
      wait_registered(target, 1);
      let target_thread = scope.spawn(|| {
        let _ = wait_u32(target, 0, None);
        done.store(1, Ordering::Release);
      });
      wait_registered(target, 2);

      target.store(1, Ordering::Release);
      wake_one(target).expect("wake one");
      let woken = wait_flag(&done, Duration::from_secs(5));

      decoy.store(1, Ordering::Release);
      wake_all(target).expect("release the bucket");
      target_thread.join().expect("target thread");
      decoy_thread.join().expect("decoy thread");
      assert!(woken, "bucket collision stranded the target wake");
    });
  }
}

#[test]
fn wait_with_max_duration_handles_mismatch_and_wakeup_without_overflow() {
  let atom = AtomicU32::new(7);
  assert_eq!(
    wait_u32(&atom, 6, Some(Duration::MAX)).expect("mismatch must not panic"),
    WaitOutcome::ValueMismatch
  );

  for dur in [Duration::MAX, Duration::from_secs(u64::MAX / 2)] {
    atom.store(0, Ordering::Release);
    thread::scope(|scope| {
      let waiter = scope.spawn(|| wait_u32(&atom, 0, Some(dur)));
      wait_registered(&atom, 1);
      atom.store(1, Ordering::Release);
      wake_all(&atom).expect("wake all");
      let outcome = waiter
        .join()
        .expect("waiter thread")
        .expect("max-duration wait");
      assert_eq!(outcome, WaitOutcome::Woken);
    });
  }
}
