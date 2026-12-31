//! Cycle price of one `spin_loop()` pause, with an empty-loop control.
//!
//! A pause hint has no observable result, so its cost only shows up as cycles per
//! iteration of a loop that does nothing else. Wall time is the wrong instrument
//! on a shared host: a neighbour can preempt the thread without changing the
//! cycles the loop itself burns. The count is therefore taken from
//! `perf stat -e cycles` over the whole process and divided by the iteration
//! count the loop reports:
//!
//! ```sh
//! cargo build --profile bench -p hio_queue --example pause
//! for mode in empty pause fence; do
//!   perf stat -e cycles,instructions -- \
//!     taskset -c 20 target/release/examples/pause --mode "$mode" --sec 1
//! done
//! ```
//!
//! `cycles(pause) - cycles(empty)` divided by the iteration count is the
//! per-pause price. `fence` runs a `compiler_fence`, the zero-instruction barrier
//! the hot wake edge relies on, so it shows what an ordered loop costs without
//! the instruction.

#![expect(
  clippy::disallowed_macros,
  reason = "the microbenchmark prints its own measurement to stdout"
)]

use std::{
  env,
  hint::{black_box, spin_loop},
  process,
  sync::atomic::{Ordering, compiler_fence},
  time::{Duration, Instant},
};

/// Iterations between clock reads: one `clock_gettime` per block is amortised
/// over 4096 pauses (about 240k cycles), so the loop stays measurement bound.
const BLOCK: u64 = 4096;

/// Loop body selected by `--mode`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
  /// Nothing but the block-counter increment: the control.
  Empty,
  /// One [`spin_loop`] per iteration.
  Pause,
  /// One `compiler_fence(SeqCst)` per iteration: ordering without an instruction.
  Fence,
}

impl Mode {
  /// Parses the `--mode` value.
  fn parse(text: &str) -> Option<Self> {
    match text {
      "empty" => Some(Self::Empty),
      "pause" => Some(Self::Pause),
      "fence" => Some(Self::Fence),
      _ => None,
    }
  }

  /// Runs `cnt` iterations of this mode's body.
  #[inline(never)]
  fn run(self, cnt: u64) {
    match self {
      Self::Empty => {
        for _ in 0..cnt {
          black_box(());
        }
      }
      Self::Pause => {
        for _ in 0..cnt {
          spin_loop();
        }
      }
      Self::Fence => {
        for _ in 0..cnt {
          compiler_fence(Ordering::SeqCst);
        }
      }
    }
  }
}

fn main() {
  let arg_li: Vec<String> = env::args().skip(1).collect();
  let mut mode = Mode::Pause;
  let mut sec = 1.0_f64;
  let mut i = 0;
  while i < arg_li.len() {
    match arg_li[i].as_str() {
      "--mode" if i + 1 < arg_li.len() => {
        match Mode::parse(&arg_li[i + 1]) {
          Some(parsed) => mode = parsed,
          None => {
            eprintln!(
              "error: unknown --mode {}, use empty|pause|fence",
              arg_li[i + 1]
            );
            process::exit(2);
          }
        }
        i += 2;
      }
      "--sec" if i + 1 < arg_li.len() => {
        sec = arg_li[i + 1].parse().unwrap_or(1.0);
        i += 2;
      }
      other => {
        eprintln!("error: unknown argument {other}");
        process::exit(2);
      }
    }
  }
  // One warm-up block: the first timed block must not absorb page faults or a
  // cold branch predictor.
  mode.run(BLOCK);
  let deadline = Instant::now() + Duration::from_secs_f64(sec.max(0.05));
  let mut iter = 0_u64;
  while Instant::now() < deadline {
    mode.run(BLOCK);
    iter += BLOCK;
  }
  black_box(iter);
  println!("iter {iter} mode {}", mode_name(mode));
}

/// Name of `mode` for the report line.
const fn mode_name(mode: Mode) -> &'static str {
  match mode {
    Mode::Empty => "empty",
    Mode::Pause => "pause",
    Mode::Fence => "fence",
  }
}
