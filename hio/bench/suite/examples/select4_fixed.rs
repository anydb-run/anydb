//! Fixed-count `chan/select4_bias` harness: four bounded channels, one selector.
//!
//! Mirrors the `hio_bench` scene (`sel_mux.rs`) but runs a fixed message count,
//! so `perf` counters divide exactly into per-message costs and the `spin-stats`
//! counters can be read from the selecting thread itself.
//!
//! ```text
//! cargo build --profile bench --no-default-features \
//!   --features bench-hiochan,spin-stats --example select4_fixed
//! taskset -c 20-31 target/release/examples/select4_fixed --mode bias --msgs 2000000
//! ```

#![expect(
  clippy::disallowed_macros,
  clippy::disallowed_methods,
  reason = "the harness prints its own thread roles and is the one comparison point that spawns real producer threads"
)]

use std::{hint::black_box, process, thread, time::Instant};

#[cfg(feature = "bench-chan")]
use crossfire::{
  mpsc::bounded_blocking as cf_bounded,
  select::{Select as CfSelect, SelectMode as CfMode},
};
use hio_chan::{Select, SelectMode, mpsc};

mod util;
use util::{MSG_CNT_DEFAULT, arg, report_stats, text_arg, tid};

/// Capacity of every channel, matching the `hio_bench` scene.
const BOUND_DEFAULT: u64 = 100;
/// Channels registered in the selector, matching the `hio_bench` scene.
const CH_CNT: usize = 4;

fn main() {
  let imp = text_arg("--impl", "hio");
  let mode = text_arg("--mode", "bias");
  let msg_cnt = arg("--msgs", MSG_CNT_DEFAULT);
  let bound = arg("--bound", BOUND_DEFAULT) as usize;
  let mode = match mode.as_str() {
    "bias" => SelectMode::Bias,
    "rr" => SelectMode::Rr,
    "rand" => SelectMode::Rand,
    other => {
      eprintln!("error: unknown --mode {other}, use bias|rr|rand");
      process::exit(2);
    }
  };
  let start = Instant::now();
  let total = match imp.as_str() {
    "hio" => run(mode, msg_cnt, bound),
    "crossfire" => run_crossfire(mode, msg_cnt, bound),
    other => {
      eprintln!("error: unknown --impl {other}, use hio|crossfire");
      process::exit(2);
    }
  };
  let elapsed = start.elapsed();
  println!(
    "impl {imp} mode {} bound {bound} messages {total} ms {:.3} ns_per_msg {:.2}",
    match mode {
      SelectMode::Bias => "bias",
      SelectMode::Rr => "rr",
      SelectMode::Rand => "rand",
    },
    elapsed.as_secs_f64() * 1e3,
    elapsed.as_nanos() as f64 / total as f64
  );
}

/// Runs the four-channel selection loop and returns the delivered message count.
fn run(mode: SelectMode, msg_cnt: u64, bound: usize) -> u64 {
  let mut rx_li = Vec::with_capacity(CH_CNT);
  let mut tx_li = Vec::with_capacity(CH_CNT);
  for _ in 0..CH_CNT {
    let (tx, rx) = mpsc::bounded_block::<u64>(bound);
    tx_li.push(tx);
    rx_li.push(rx);
  }
  let mut sel = Select::new(mode);
  for (idx, rx) in rx_li.iter().enumerate() {
    assert_eq!(sel.add(rx).expect("fresh slot"), idx, "select slot order");
  }
  let mut join_li = Vec::with_capacity(CH_CNT);
  for (worker, tx) in tx_li.iter().enumerate() {
    let tx = tx.clone();
    join_li.push(thread::spawn(move || {
      eprintln!("role=producer{worker} tid={}", tid());
      for seq in 0..msg_cnt {
        tx.send(worker as u64 + 1).expect("selector alive");
        black_box(seq);
      }
      report_stats(&format!("producer{worker}"));
    }));
  }
  eprintln!("role=selector tid={}", tid());
  let total = msg_cnt * CH_CNT as u64;
  let mut got = 0_u64;
  let mut checksum = 0_u64;
  while got < total {
    let tok = sel.select().expect("selector");
    let slot = tok.slot_idx();
    checksum = checksum.wrapping_add(tok.recv(&rx_li[slot]));
    got += 1;
  }
  report_stats("selector");
  for job in join_li {
    job.join().expect("producer");
  }
  drop(tx_li);
  assert_eq!(got, total, "select lost messages");
  black_box(checksum);
  got
}

/// Runs `crossfire`'s selection loop over the same four bounded channels.
#[cfg(feature = "bench-chan")]
fn run_crossfire(mode: SelectMode, msg_cnt: u64, bound: usize) -> u64 {
  let mut rx_li = Vec::with_capacity(CH_CNT);
  let mut tx_li = Vec::with_capacity(CH_CNT);
  for _ in 0..CH_CNT {
    let (tx, rx) = cf_bounded::<u64>(bound);
    tx_li.push(tx);
    rx_li.push(rx);
  }
  let cf_mode = match mode {
    SelectMode::Bias => CfMode::Bias,
    SelectMode::Rr => CfMode::RR,
    SelectMode::Rand => CfMode::Rand,
  };
  let mut sel = CfSelect::new_with(cf_mode);
  for rx in &rx_li {
    sel.add(rx);
  }
  let mut join_li = Vec::with_capacity(CH_CNT);
  for (worker, tx) in tx_li.iter().enumerate() {
    let tx = tx.clone();
    join_li.push(thread::spawn(move || {
      eprintln!("role=producer{worker} tid={}", tid());
      for _ in 0..msg_cnt {
        tx.send(worker as u64 + 1).expect("selector alive");
      }
    }));
  }
  eprintln!("role=selector tid={}", tid());
  let total = msg_cnt * CH_CNT as u64;
  let mut got = 0_u64;
  let mut checksum = 0_u64;
  while got < total {
    let res = sel.select().expect("selector");
    for rx in &rx_li {
      if res == *rx {
        let val = rx.read_select(res).expect("selected value");
        checksum = checksum.wrapping_add(val);
        got += 1;
        break;
      }
    }
  }
  for job in join_li {
    job.join().expect("producer");
  }
  drop(tx_li);
  assert_eq!(got, total, "select lost messages");
  black_box(checksum);
  got
}

/// `crossfire` only builds under `bench-chan`.
#[cfg(not(feature = "bench-chan"))]
fn run_crossfire(_mode: SelectMode, _msgs: u64, _bound: usize) -> u64 {
  eprintln!("error: build with --features bench-chan for --impl crossfire");
  process::exit(2);
}
