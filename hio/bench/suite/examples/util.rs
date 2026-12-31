//! Argument and reporting helpers shared by the fixed-count harnesses.

use std::{env, fs};

#[cfg(all(feature = "spin-stats", feature = "bench-hiochan"))]
use hio_chan::spin_stat as chan_spin_stat;
#[cfg(feature = "spin-stats")]
use hio_queue::spin_stat;

/// Messages each producer sends on one run.
pub(crate) const MSG_CNT_DEFAULT: u64 = 2_000_000;

/// Reads one numeric `--name value` argument, falling back to `default`.
pub(crate) fn arg(name: &str, default: u64) -> u64 {
  let arg_li: Vec<String> = env::args().collect();
  let mut i = 1;
  while i + 1 < arg_li.len() {
    if arg_li[i] == name {
      return arg_li[i + 1].parse().expect("numeric argument");
    }
    i += 1;
  }
  default
}

/// Reads one textual `--name value` argument, falling back to `default`.
pub(crate) fn text_arg(name: &str, default: &str) -> String {
  let arg_li: Vec<String> = env::args().collect();
  let mut i = 1;
  while i + 1 < arg_li.len() {
    if arg_li[i] == name {
      return arg_li[i + 1].clone();
    }
    i += 1;
  }
  default.to_string()
}

/// OS thread id of the calling thread, read from `/proc/thread-self` so the
/// report can name which `perf stat --per-thread` line belongs to which role.
pub(crate) fn tid() -> u64 {
  fs::read_link("/proc/thread-self")
    .ok()
    .and_then(|path| {
      path
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(|text| text.parse().ok())
    })
    .unwrap_or(0)
}

/// Prints the calling thread's hio spin counters; a default build pays nothing.
pub(crate) fn report_stats(role: &str) {
  #[cfg(feature = "spin-stats")]
  {
    let queue = spin_stat::take();
    #[cfg(feature = "bench-hiochan")]
    eprintln!(
      "stats role={role} queue={queue:?} chan={:?}",
      chan_spin_stat::take()
    );
    #[cfg(not(feature = "bench-hiochan"))]
    eprintln!("stats role={role} queue={queue:?}");
  }
  #[cfg(not(feature = "spin-stats"))]
  let _ = role;
}
