//! Tests for cache-line padding, adaptive backoff, and asymmetric barriers.

#![expect(
  clippy::disallowed_methods,
  reason = "the test drives real producer, consumer and parker threads across cores"
)]
use core::{
  mem::align_of,
  sync::atomic::{AtomicU8, AtomicUsize, Ordering},
};
use std::{sync::Arc, thread};

use hio_queue::{
  Backoff, BackoffCfg, CachePad,
  barrier::{heavy_barrier, light_barrier},
};

#[test]
fn cache_pad_alignment_matches_target_arch() {
  #[cfg(any(
    target_arch = "x86_64",
    target_arch = "aarch64",
    target_arch = "arm64ec",
    target_arch = "powerpc64",
  ))]
  assert_eq!(align_of::<CachePad<u8>>(), 128);

  #[cfg(not(any(
    target_arch = "x86_64",
    target_arch = "aarch64",
    target_arch = "arm64ec",
    target_arch = "powerpc64",
    target_arch = "arm",
    target_arch = "mips",
    target_arch = "mips32r6",
    target_arch = "riscv32",
  )))]
  assert_eq!(align_of::<CachePad<u8>>(), 64);

  let mut padded = CachePad::new(7u32);
  *padded = 42;
  assert_eq!(padded.0, 42);
}

#[test]
fn backoff_progresses_to_completion() {
  let mut bo = Backoff::with_cfg(BackoffCfg::new(2, 3));
  assert!(!bo.is_done());
  bo.spin();
  bo.spin();
  while !bo.is_done() {
    bo.snooze();
  }
  assert!(bo.is_done());
  bo.reset();
  assert!(!bo.is_done());
}

#[test]
fn dekker_asymmetric_no_reorder() {
  struct DekkerPair {
    x: CachePad<AtomicUsize>,
    y: CachePad<AtomicUsize>,
    rx: CachePad<AtomicUsize>,
    ry: CachePad<AtomicUsize>,
    go: CachePad<AtomicU8>,
    done: CachePad<AtomicU8>,
  }

  let pair = Arc::new(DekkerPair {
    x: CachePad::new(AtomicUsize::new(0)),
    y: CachePad::new(AtomicUsize::new(0)),
    rx: CachePad::new(AtomicUsize::new(0)),
    ry: CachePad::new(AtomicUsize::new(0)),
    go: CachePad::new(AtomicU8::new(0)),
    done: CachePad::new(AtomicU8::new(0)),
  });

  let round_cnt = if cfg!(miri) { 64usize } else { 4_000usize };

  let peer = Arc::clone(&pair);
  let handle = thread::spawn(move || {
    for round in 1..=round_cnt {
      while peer.go.load(Ordering::Acquire) as usize != (round & 1) + 1 {
        thread::yield_now();
      }
      // Slow edge: heavy_barrier orders store to `y` against subsequent load of `x`.
      peer.y.store(1, Ordering::Release);
      heavy_barrier();
      let seen_x = peer.x.load(Ordering::Acquire);
      peer.ry.store(seen_x, Ordering::Relaxed);
      peer.done.fetch_add(1, Ordering::Release);
    }
  });

  let mut both_zero_cnt = 0usize;
  for round in 1..=round_cnt {
    pair.x.store(0, Ordering::Relaxed);
    pair.y.store(0, Ordering::Relaxed);
    pair.done.store(0, Ordering::Relaxed);
    let token = ((round & 1) + 1) as u8;
    pair.go.store(token, Ordering::Release);

    // Hot edge: light_barrier pairs with heavy_barrier on peer.
    pair.x.store(1, Ordering::Release);
    light_barrier();
    let seen_y = pair.y.load(Ordering::Acquire);
    pair.rx.store(seen_y, Ordering::Relaxed);

    while pair.done.load(Ordering::Acquire) == 0 {
      thread::yield_now();
    }
    if pair.rx.load(Ordering::Relaxed) == 0 && pair.ry.load(Ordering::Relaxed) == 0 {
      both_zero_cnt += 1;
    }
  }
  handle.join().expect("join dekker peer");
  assert_eq!(
    both_zero_cnt, 0,
    "asymmetric barrier allowed StoreLoad reorder"
  );
}
