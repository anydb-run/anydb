//! Microbenchmarks for `0_base_r37b01` (`hio_sync`).

use core::{
  hint::black_box,
  pin::{Pin, pin},
  task::{Context, Waker},
};
use std::{
  error::Error,
  io::{Write, stdout},
  time::Instant,
};

use hio_sync::{Notified, Notify};

fn bench_notify_empty(iters: u64) -> f64 {
  let notify = Notify::new();
  for _ in 0..10_000 {
    notify.notify_waiter_li();
  }
  let start = Instant::now();
  for _ in 0..iters {
    notify.notify_waiter_li();
    black_box(&notify);
  }
  start.elapsed().as_nanos() as f64 / iters as f64
}

fn bench_notify_waiters(batch: usize, waiters_per_notify: usize, rounds: usize) -> f64 {
  let notifies: Vec<Notify> = (0..batch).map(|_| Notify::new()).collect();
  let mut futs: Vec<Pin<Box<Notified<'_>>>> = Vec::with_capacity(batch * waiters_per_notify);
  for n in &notifies {
    for _ in 0..waiters_per_notify {
      futs.push(Box::pin(n.notified()));
    }
  }
  let mut cx = Context::from_waker(Waker::noop());

  // Warmup
  for _ in 0..10 {
    for fut in &mut futs {
      let _ = fut.as_mut().poll(&mut cx);
    }
    for n in &notifies {
      n.notify_waiter_li();
    }
    for fut in &mut futs {
      let _ = fut.as_mut().poll(&mut cx);
    }
  }

  let mut total_notify_ns = 0_u128;
  for _ in 0..rounds {
    for fut in &mut futs {
      let _ = fut.as_mut().poll(&mut cx);
    }
    let start = Instant::now();
    for n in &notifies {
      n.notify_waiter_li();
    }
    total_notify_ns += start.elapsed().as_nanos();
    for fut in &mut futs {
      let _ = fut.as_mut().poll(&mut cx);
    }
  }
  total_notify_ns as f64 / (batch * rounds) as f64
}

fn bench_notify_single_roundtrip(iters: u64) -> f64 {
  let notify = Notify::new();
  let mut fut = pin!(notify.notified());
  let mut cx = Context::from_waker(Waker::noop());
  for _ in 0..10_000 {
    let _ = fut.as_mut().enable();
    notify.notify_waiter_li();
    let _ = fut.as_mut().poll(&mut cx);
  }
  let start = Instant::now();
  for _ in 0..iters {
    let _ = fut.as_mut().enable();
    notify.notify_waiter_li();
    let _ = black_box(fut.as_mut().poll(&mut cx));
  }
  start.elapsed().as_nanos() as f64 / iters as f64
}

fn main() -> Result<(), Box<dyn Error>> {
  let mut out = stdout().lock();
  let empty_ns = bench_notify_empty(10_000_000);
  let single_batch_ns = bench_notify_waiters(4_096, 1, 200);
  let multi4_batch_ns = bench_notify_waiters(4_096, 4, 100);
  let single_rt_ns = bench_notify_single_roundtrip(2_000_000);

  writeln!(out, "sync/notify_waiter_li_empty:    {empty_ns:.2} ns/op")?;
  writeln!(
    out,
    "sync/notify_waiter_li_single:   {single_batch_ns:.2} ns/op"
  )?;
  writeln!(
    out,
    "sync/notify_waiter_li_multi4:   {multi4_batch_ns:.2} ns/op"
  )?;
  writeln!(
    out,
    "sync/notify_single_roundtrip:   {single_rt_ns:.2} ns/op"
  )?;
  Ok(())
}
