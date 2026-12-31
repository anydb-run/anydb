//! Stress regression for `MpmcSeg` block reclamation.
//!
//! A consumer claims its head ticket before touching the slot, and the reader
//! that finishes a block hands it to the spare pool while a janitor frees those
//! slots. The regular suite is far too short to meet that window, hence
//! `#[ignore]`: run it long under a sanitizer after touching `claim_read_slot`,
//! `read_slot` or `trim_spare`.
//!
//! `--target` keeps the sanitizer off the host build of proc macros:
//!
//! ```sh
//! RUSTFLAGS="-Zsanitizer=address" cargo test -p hio_queue --test seg_reclaim --target aarch64-apple-darwin -- --ignored --nocapture
//! ```

#![expect(
  clippy::disallowed_methods,
  clippy::disallowed_macros,
  reason = "the test drives real producer, consumer and parker threads across cores"
)]
#[path = "support/raw.rs"]
mod raw;

use core::{
  hint::black_box,
  sync::atomic::{AtomicBool, AtomicUsize, Ordering},
  time::Duration,
};
use std::{env, sync::Arc, thread, time::Instant};

use hio_queue::MpmcSeg;
use raw::*;

/// Seconds one round keeps its threads running.
const STRESS_SEC: u64 = 3;
/// Producers feeding the queue in every round.
const PRODUCER_CNT: u64 = 10;
/// Consumers of the default round.
const CONSUMER_CNT: u64 = 10;
/// Far more readers than one block holds slots, so reclamation keeps racing.
const CONSUMER_CNT_FALLBACK: u64 = 300;

/// Runs producers, tight-polling consumers and a `trim_spare` janitor against one
/// queue, then asserts every message arrived exactly once.
fn stress(consumer_cnt: u64) {
  let q = Arc::new(MpmcSeg::<u64>::new());
  let stop = Arc::new(AtomicBool::new(false));
  let start = Instant::now();
  let producer_li: Vec<_> = (0..PRODUCER_CNT)
    .map(|p| {
      let (q, stop) = (Arc::clone(&q), Arc::clone(&stop));
      thread::spawn(move || {
        let mut i = 0_u64;
        while !stop.load(Ordering::Relaxed) {
          q.push((p << 32) | i);
          i += 1;
        }
        i
      })
    })
    .collect();
  let consumer_li: Vec<_> = (0..consumer_cnt)
    .map(|_| {
      let (q, stop) = (Arc::clone(&q), Arc::clone(&stop));
      thread::spawn(move || {
        // No yield: a consumer that finds the queue empty re-enters
        // `claim_read_slot` at once, which is where it meets a recycled block.
        let (mut sum, mut cnt) = (0_u64, 0_u64);
        while !stop.load(Ordering::Relaxed) {
          if let Some(v) = q.t_pop() {
            sum = sum.wrapping_add(v);
            cnt += 1;
          }
        }
        (sum, cnt)
      })
    })
    .collect();
  let janitor = {
    let (q, stop) = (Arc::clone(&q), Arc::clone(&stop));
    thread::spawn(move || {
      let mut freed = 0_usize;
      while !stop.load(Ordering::Relaxed) {
        freed += q.trim_spare();
      }
      freed
    })
  };
  while start.elapsed() < Duration::from_secs(STRESS_SEC) {
    thread::sleep(Duration::from_millis(1));
  }
  stop.store(true, Ordering::Release);

  let (mut expect_sum, mut expect_cnt) = (0_u64, 0_u64);
  for (p, h) in producer_li.into_iter().enumerate() {
    let n = h.join().expect("producer");
    let p = p as u64;
    expect_sum = expect_sum.wrapping_add(n * (p << 32) + n * n.saturating_sub(1) / 2);
    expect_cnt += n;
  }
  let (mut sum, mut cnt) = (0_u64, 0_u64);
  for h in consumer_li {
    let (s, c) = h.join().expect("consumer");
    sum = sum.wrapping_add(s);
    cnt += c;
  }
  while let Some(v) = q.t_pop() {
    sum = sum.wrapping_add(v);
    cnt += 1;
  }
  let freed = janitor.join().expect("janitor");
  assert_eq!(cnt, expect_cnt, "lost or duplicated messages");
  assert_eq!(sum, expect_sum, "checksum drift");
  assert!(
    freed > 0,
    "the janitor freed no block, so the window was never open"
  );
}

#[test]
#[ignore = "stress round of a few seconds, run it under a sanitizer"]
fn hot_poll_consumer_meets_recycled_block() {
  stress(CONSUMER_CNT);
}

#[test]
#[ignore = "stress round of a few seconds, run it under a sanitizer"]
fn many_consumers_keep_reclamation_exact() {
  stress(CONSUMER_CNT_FALLBACK);
}

/// Producers of the issue-212 admission gate.
const GATE_PRODUCER_CNT: usize = 16;
/// Consumers of the issue-212 admission gate.
const GATE_CONSUMER_CNT: usize = 16;
/// Messages per producer in one gate round; several blocks deep at 63 slots each.
///
/// Debug builds run a smaller round: the gate is an admission bar for release
/// runs, and an interpreted or unoptimized build only needs the shape.
#[cfg(not(debug_assertions))]
const GATE_MSG_PER_PROD: usize = 200_000;
/// Debug-build round size; see [`GATE_MSG_PER_PROD`].
#[cfg(debug_assertions)]
const GATE_MSG_PER_PROD: usize = 4_000;
/// Rounds the gate runs by default; the fetch_add claim needed about one crash
/// in fourteen, so a hundred clean rounds is the bar issue 212 set.
#[cfg(not(debug_assertions))]
const GATE_ROUND_CNT: usize = 100;
/// Debug-build round count; the release bar is [`GATE_ROUND_CNT`].
#[cfg(debug_assertions)]
const GATE_ROUND_CNT: usize = 2;

/// Runs one 16 producer / 16 consumer round and asserts exact delivery.
fn gate_round(round: usize, per: usize) {
  let q = Arc::new(MpmcSeg::<u64>::new());
  let prod_li: Vec<_> = (0..GATE_PRODUCER_CNT)
    .map(|p| {
      let q = Arc::clone(&q);
      thread::spawn(move || {
        for i in 0..per {
          q.push(((p as u64) << 40) | i as u64);
          // Deschedule around block boundaries so peers run several blocks
          // ahead, which is the shape that opened the reclaim window.
          if i % 61 == 0 {
            thread::yield_now();
          }
        }
      })
    })
    .collect();
  // The janitor keeps `recycle_block` on its free-the-block arm instead of the
  // spare-pool arm, so a stale block reference is used-after-free, not reused.
  let done = Arc::new(AtomicBool::new(false));
  let janitor = {
    let (q, done) = (Arc::clone(&q), Arc::clone(&done));
    thread::spawn(move || {
      let mut freed = 0_usize;
      while !done.load(Ordering::Acquire) {
        freed += q.trim_spare();
        thread::yield_now();
      }
      freed
    })
  };
  let total = (GATE_PRODUCER_CNT * per) as u64;
  let got = Arc::new(AtomicUsize::new(0));
  let cons_li: Vec<_> = (0..GATE_CONSUMER_CNT)
    .map(|_| {
      let (q, got) = (Arc::clone(&q), Arc::clone(&got));
      thread::spawn(move || {
        // No yield on a miss: re-entering `claim_read_slot` at once is what
        // meets a block a peer recycled.
        while (got.load(Ordering::Acquire) as u64) < total {
          if let Some(v) = q.t_pop() {
            black_box(v);
            got.fetch_add(1, Ordering::AcqRel);
          }
        }
      })
    })
    .collect();
  for h in prod_li {
    h.join().expect("producer");
  }
  for h in cons_li {
    h.join().expect("consumer");
  }
  done.store(true, Ordering::Release);
  let freed = janitor.join().expect("janitor");
  let mut left = 0;
  while q.t_pop().is_some() {
    left += 1;
  }
  assert_eq!(
    got.load(Ordering::Acquire) as u64 + left,
    total,
    "round {round} lost or duplicated messages"
  );
  assert_eq!(left, 0, "round {round} left messages after every join");
  assert!(freed > 0, "round {round} never freed a recycled block");
}

/// Admission gate for any `MpmcSeg` ticket-claim or block-reclaim change.
///
/// `02a3d77` (fetch_add ticket claim plus ticket-indexed block lookup) crashed
/// in `try_pop` roughly once in fourteen rounds of this shape; the CAS claim
/// this gate now covers is expected to stay at zero. Run it explicitly:
///
/// ```sh
/// cargo test -p hio_queue --release --test seg_reclaim -- --ignored --nocapture
/// ```
///
/// Env knobs: `HIO_MPMC_ROUND` rounds (default 100), `HIO_MPMC_PER_PROD`
/// messages per producer (default 200 000).
#[test]
#[ignore = "16x16 x 100 rounds admission gate, run it explicitly after touching claim or reclaim"]
fn seg_mpmc_16x16_reclaim_rounds() {
  let rounds = env_usize("HIO_MPMC_ROUND", GATE_ROUND_CNT);
  let per = env_usize("HIO_MPMC_PER_PROD", GATE_MSG_PER_PROD);
  println!("gate: {rounds} rounds x {GATE_PRODUCER_CNT}x{GATE_CONSUMER_CNT} x {per} msg");
  for round in 0..rounds {
    gate_round(round, per);
    if round % 10 == 9 {
      println!("gate round {}/{}", round + 1, rounds);
    }
  }
}

/// Reads a positive `usize` knob, falling back to `default`.
fn env_usize(key: &str, default: usize) -> usize {
  env::var(key)
    .ok()
    .and_then(|s| s.parse::<usize>().ok())
    .filter(|v| *v > 0)
    .unwrap_or(default)
}
