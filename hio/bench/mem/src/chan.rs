//! Isolated channel resident-memory measurements for `hio_bench_mem`.

use core::{hint::black_box, mem::size_of_val, time::Duration};
use std::{path::Path, process::Stdio, thread::sleep};

use crossfire::mpmc::bounded_blocking;
use hio::chan::mpmc::{bounded_block, unbounded_block};

use crate::{
  client::spawn_child,
  proto::{FLOOD, IDLE_CAP, IDLE_CHAN},
  rss,
};

/// Per-channel resident bytes of `IDLE_CHAN` idle bounded MPMC pairs.
fn idle_chan_resident<H, F: Fn() -> H>(build: F) -> Option<u64> {
  let before = rss::rss_byte()?;
  let mut held = Vec::with_capacity(IDLE_CHAN);
  for _ in 0..IDLE_CHAN {
    held.push(build());
  }
  let after = rss::rss_byte()?;
  black_box(&held);
  drop(held);
  Some(after.saturating_sub(before) / IDLE_CHAN as u64)
}

/// Per-channel resident bytes of the `hio` idle MPMC channel.
fn idle_chan_hio() -> Option<u64> {
  idle_chan_resident(|| {
    let pair = bounded_block::<u64>(IDLE_CAP);
    let endpoint = size_of_val(&pair.0) + size_of_val(&pair.1);
    black_box(endpoint);
    pair
  })
}

/// Per-channel resident bytes of the `crossfire` idle MPMC channel.
fn idle_chan_cf() -> Option<u64> {
  idle_chan_resident(|| {
    let pair = bounded_blocking::<u64>(IDLE_CAP);
    let endpoint = size_of_val(&pair.0) + size_of_val(&pair.1);
    black_box(endpoint);
    pair
  })
}

/// Pushes one million messages into an unbounded channel, then reports the
/// resident share reclaimed one second after dropping it.
fn flood_reclaim() -> Option<u64> {
  let before = rss::rss_byte()?;
  let (tx, rx) = unbounded_block::<u64>();
  for idx in 0..FLOOD {
    tx.send(idx).expect("flood send");
  }
  let peak = rss::rss_byte()?;
  drop(tx);
  drop(rx);
  sleep(Duration::from_secs(1));
  let after = rss::rss_byte()?;
  let span = peak.saturating_sub(before);
  Some(
    peak
      .saturating_sub(after)
      .saturating_mul(100)
      .checked_div(span)
      .expect("the flood must grow the resident set"),
  )
}

/// Runs one `chan-resident` child and returns its single measured value.
fn run_chan_child(exe: &Path, target: &str) -> u64 {
  let child = spawn_child(
    exe,
    &["--role", "chan-resident-child", "--target", target],
    &[],
    Stdio::null(),
    Stdio::piped(),
  );
  let out = child.wait_with_output().expect("wait chan-resident child");
  assert!(
    out.status.success(),
    "chan-resident child failed for {target}"
  );
  let text = String::from_utf8_lossy(&out.stdout);
  let line = text
    .lines()
    .find(|line| line.starts_with("RESULT "))
    .expect("chan-resident child result");
  line["RESULT ".len()..]
    .trim()
    .parse()
    .expect("chan-resident child value")
}

/// Runs the channel resident-memory arms, each in a fresh child process.
pub(crate) fn run_chan_resident(exe: &Path) {
  println!("| runtime | scene | value | unit |");
  println!("| --- | --- | ---: | --- |");
  for (target, rt_name) in [("hio", "hio+chan"), ("cf", "crossfire")] {
    let value = run_chan_child(exe, target);
    println!("| {rt_name} | idle_mpmc_10k | {value} | bytes/channel |");
  }
  let reclaim = run_chan_child(exe, "flood");
  println!("| hio+chan | flood_reclaim | {reclaim} | % |");
}

/// Runs one channel measurement in this fresh process and prints its value.
pub(crate) fn run_chan_resident_child(target: &str) {
  let value = match target {
    "hio" => idle_chan_hio(),
    "cf" => idle_chan_cf(),
    "flood" => flood_reclaim(),
    other => panic!("unknown --target: {other}"),
  };
  println!("RESULT {}", value.expect("channel resident measurement"));
}
