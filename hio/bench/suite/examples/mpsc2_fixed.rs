//! Fixed-count 2-producer/1-consumer channel comparison for the cache audit.
//!
//! The benchmark matrix calibrates its batch size to a wall-clock window, which
//! makes `instr/unit` depend on how loaded the host was during that calibration
//! (issue 227 measured a 49% spread during one loaded minute). This harness runs
//! a fixed message count instead, so `perf stat` counts divide by an exact unit
//! total and the instruction, cycle, branch-miss and L1-miss figures stay
//! comparable on a shared machine.
//!
//! ```sh
//! cargo build --profile bench -p hio_bench --features bench-hiochan,bench-chan \
//!   --example mpsc2_fixed
//! for imp in hio std crossbeam; do
//!   perf stat -e instructions,cycles,branch-misses,L1-dcache-load-misses -- \
//!     taskset -c 20-31 target/release/examples/mpsc2_fixed \
//!     --impl "$imp" --msgs 2000000 --cap 100
//! done
//! ```
//!
//! The scene mirrors `chan/mpsc2_b100`: two producers, one consumer, a bounded
//! queue of 100 slots, blocking `send` and `recv`, and a `u64` payload.

#![expect(
  clippy::disallowed_macros,
  clippy::disallowed_methods,
  reason = "the harness prints its own thread roles and is the one comparison point that spawns real producer threads and keeps the std channel as a baseline"
)]

use std::{hint::black_box, process, sync::mpsc::sync_channel, thread, time::Instant};

use hio_chan::mpsc;

mod util;
use util::{MSG_CNT_DEFAULT, arg, report_stats, text_arg, tid};

fn main() {
  let imp = text_arg("--impl", "hio");
  let msg_cnt = arg("--msgs", MSG_CNT_DEFAULT);
  let cap = arg("--cap", 100) as usize;
  let prod = arg("--prod", 2);
  let start = Instant::now();
  let total = match imp.as_str() {
    "hio" => run_hio(msg_cnt, cap, prod),
    "std" => run_std(msg_cnt, cap, prod),
    "crossbeam" => run_crossbeam(msg_cnt, cap, prod),
    other => {
      eprintln!("error: unknown --impl {other}, use hio|std|crossbeam");
      process::exit(2);
    }
  };
  let elapsed = start.elapsed();
  println!(
    "impl {imp} cap {cap} messages {total} ms {:.3} ns_per_msg {:.2}",
    elapsed.as_secs_f64() * 1e3,
    elapsed.as_nanos() as f64 / total as f64
  );
}

/// Runs the hio bounded MPSC ring: two producers, one consumer.
fn run_hio(msg_cnt: u64, cap: usize, prod: u64) -> u64 {
  let (tx, rx) = mpsc::bounded_block::<u64>(cap);
  let mut join_li = Vec::new();
  for producer in 0..prod {
    let tx = tx.clone();
    join_li.push(thread::spawn(move || {
      eprintln!("role=producer{producer} tid={}", tid());
      for seq in 0..msg_cnt {
        tx.send(producer << 32 | seq).expect("receiver alive");
      }
      report_stats(&std::format!("producer{producer}"));
    }));
  }
  drop(tx);
  eprintln!("role=consumer tid={}", tid());
  let mut sum = 0_u64;
  let mut got = 0_u64;
  while let Ok(val) = rx.recv() {
    sum = sum.wrapping_add(val);
    got += 1;
  }
  report_stats("consumer");
  for job in join_li {
    job.join().expect("producer");
  }
  if got != msg_cnt * prod {
    eprintln!("error: received {got}, expected {}", msg_cnt * prod);
    process::exit(1);
  }
  black_box(sum);
  got
}

/// Runs the standard library's bounded synchronous channel under the same shape.
fn run_std(msg_cnt: u64, cap: usize, prod: u64) -> u64 {
  let (tx, rx) = sync_channel::<u64>(cap);
  let mut join_li = Vec::new();
  for producer in 0..prod {
    let tx = tx.clone();
    join_li.push(thread::spawn(move || {
      eprintln!("role=producer{producer} tid={}", tid());
      for seq in 0..msg_cnt {
        tx.send(producer << 32 | seq).expect("receiver alive");
      }
    }));
  }
  drop(tx);
  eprintln!("role=consumer tid={}", tid());
  let mut sum = 0_u64;
  let mut got = 0_u64;
  while let Ok(val) = rx.recv() {
    sum = sum.wrapping_add(val);
    got += 1;
  }
  for job in join_li {
    job.join().expect("producer");
  }
  if got != msg_cnt * prod {
    eprintln!("error: received {got}, expected {}", msg_cnt * prod);
    process::exit(1);
  }
  black_box(sum);
  got
}

/// Runs `crossbeam-channel`'s bounded channel under the same shape.
fn run_crossbeam(msg_cnt: u64, cap: usize, prod: u64) -> u64 {
  let (tx, rx) = crossbeam_channel::bounded::<u64>(cap);
  let mut join_li = Vec::new();
  for producer in 0..prod {
    let tx = tx.clone();
    join_li.push(thread::spawn(move || {
      eprintln!("role=producer{producer} tid={}", tid());
      for seq in 0..msg_cnt {
        tx.send(producer << 32 | seq).expect("receiver alive");
      }
    }));
  }
  drop(tx);
  eprintln!("role=consumer tid={}", tid());
  let mut sum = 0_u64;
  let mut got = 0_u64;
  while let Ok(val) = rx.recv() {
    sum = sum.wrapping_add(val);
    got += 1;
  }
  for job in join_li {
    job.join().expect("producer");
  }
  if got != msg_cnt * prod {
    eprintln!("error: received {got}, expected {}", msg_cnt * prod);
    process::exit(1);
  }
  black_box(sum);
  got
}
