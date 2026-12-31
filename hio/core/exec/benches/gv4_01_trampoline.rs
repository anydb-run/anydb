//! Benchmark for GV4_01: trampoline wake scheduling must not scale with depth.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  hint::black_box,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::{
  error::Error,
  io::{Error as IoError, Write, stdout},
  rc::Rc,
  time::Instant,
};

use hio_exec::Trampoline;

type DynResult<T> = Result<T, Box<dyn Error>>;

const WAKE_WARMUP_CNT: usize = 10;
const WAKE_SAMPLE_CNT: usize = 100;
const SHALLOW_DEPTH: usize = 100;
const DEEP_DEPTH: usize = 10_000;
const MAX_RATIO: f64 = 2.0;

struct ProbeLeaf {
  poll_cnt: Rc<Cell<usize>>,
  waker_out: Rc<RefCell<Option<Waker>>>,
}

impl Future for ProbeLeaf {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    self.poll_cnt.set(self.poll_cnt.get() + 1);
    *self.waker_out.borrow_mut() = Some(cx.waker().clone());
    Poll::Pending
  }
}

fn nested_frames(
  trampoline: &Trampoline,
  depth: usize,
  poll_cnt: Rc<Cell<usize>>,
  waker_out: Rc<RefCell<Option<Waker>>>,
) -> Pin<Box<dyn Future<Output = ()>>> {
  let trampoline = trampoline.clone();
  Box::pin(async move {
    if depth == 0 {
      ProbeLeaf {
        poll_cnt,
        waker_out,
      }
      .await;
      return;
    }
    let next = trampoline.clone();
    let child = nested_frames(&next, depth - 1, poll_cnt, waker_out);
    trampoline.run_boxed(child).await;
  })
}

fn per_wake_ns(depth: usize) -> DynResult<f64> {
  let trampoline = Trampoline::new();
  let poll_cnt = Rc::new(Cell::new(0_usize));
  let waker_out = Rc::new(RefCell::new(None::<Waker>));
  let fut = trampoline.run(nested_frames(
    &trampoline,
    depth,
    Rc::clone(&poll_cnt),
    Rc::clone(&waker_out),
  ));
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  if fut.as_mut().poll(&mut cx).is_ready() {
    return Err("trampoline root completed before measuring".into());
  }
  for _ in 0..WAKE_WARMUP_CNT {
    let waker = waker_out
      .borrow()
      .clone()
      .ok_or_else(|| IoError::other("leaf waker missing"))?;
    waker.wake_by_ref();
    if fut.as_mut().poll(&mut cx).is_ready() {
      return Err("trampoline root completed during warmup".into());
    }
  }
  let before = poll_cnt.get();
  let start = Instant::now();
  for _ in 0..WAKE_SAMPLE_CNT {
    let waker = waker_out
      .borrow()
      .clone()
      .ok_or_else(|| IoError::other("leaf waker missing"))?;
    waker.wake_by_ref();
    if black_box(fut.as_mut().poll(&mut cx)).is_ready() {
      return Err("trampoline root completed during sample".into());
    }
  }
  let elapsed_ns = start.elapsed().as_nanos() as f64;
  if poll_cnt.get() != before + WAKE_SAMPLE_CNT {
    return Err("leaf poll count diverged from wake count".into());
  }
  Ok(elapsed_ns / WAKE_SAMPLE_CNT as f64)
}

fn main() -> DynResult<()> {
  let mut out = stdout().lock();
  let shallow = per_wake_ns(SHALLOW_DEPTH)?;
  let deep = per_wake_ns(DEEP_DEPTH)?;
  let ratio = deep / shallow;
  writeln!(
    out,
    "exec/trampoline_wake_depth_{SHALLOW_DEPTH}: {shallow:.2} ns/wake"
  )?;
  writeln!(
    out,
    "exec/trampoline_wake_depth_{DEEP_DEPTH}: {deep:.2} ns/wake"
  )?;
  writeln!(out, "exec/trampoline_wake_ratio: {ratio:.3}")?;
  if ratio >= MAX_RATIO {
    return Err(IoError::other(format!("trampoline wake ratio {ratio:.3} >= {MAX_RATIO}")).into());
  }
  Ok(())
}
