//! r7a2c: local plugin contexts observe the active CPU meter.

use core::{
  cell::Cell,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::num::NonZeroU32;

use anydb_base::{
  Error, Result as BaseResult,
  cpu::{CpuClock, CpuMeter},
};
use anydb_plugin_spi::{LocalPluginCallCtx, PluginHost};

thread_local! {
  static CLOCK_NS: Cell<u64> = const { Cell::new(0) };
  static FAIL_CALL_CNT: Cell<u64> = const { Cell::new(0) };
  static FAIL_AT: Cell<u64> = const { Cell::new(0) };
}

struct StepClock;

impl CpuClock for StepClock {
  fn thread_ns() -> BaseResult<u64> {
    CLOCK_NS.with(|now| {
      let next = now.get().saturating_add(1_000_000);
      now.set(next);
      Ok(next)
    })
  }
}

struct FailOnceClock;

impl CpuClock for FailOnceClock {
  fn thread_ns() -> BaseResult<u64> {
    FAIL_CALL_CNT.with(|cnt| {
      let call = cnt.get().saturating_add(1);
      cnt.set(call);
      if call == FAIL_AT.with(Cell::get) {
        return Err(Error::Internal("clock failed"));
      }
      Ok(call.saturating_mul(1_000_000))
    })
  }
}

fn ready<F: Future>(future: F) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  match pin!(future).as_mut().poll(&mut cx) {
    Poll::Ready(out) => out,
    Poll::Pending => panic!("test future unexpectedly yielded"),
  }
}

#[test]
fn local_plugin_context_reports_cpu_limit() {
  CLOCK_NS.with(|cell| cell.set(0));
  let mut meter = CpuMeter::with_clock::<StepClock>(Some(NonZeroU32::new(1).unwrap()));
  let outcome = ready(meter.track(async {
    let ctx = LocalPluginCallCtx::new(None, None);
    ctx.is_aborted()
  }));
  assert!(outcome.expect("CPU track result"));
  let ctx = LocalPluginCallCtx::new(None, None);
  assert!(!ctx.is_aborted(), "CPU state must not leak after the meter");
}

#[test]
fn local_plugin_context_fails_closed_on_clock_error() {
  FAIL_CALL_CNT.with(|cell| cell.set(0));
  FAIL_AT.with(|cell| cell.set(2));
  let mut meter = CpuMeter::with_clock::<FailOnceClock>(Some(NonZeroU32::new(1).unwrap()));
  let outcome = ready(meter.track(async {
    let ctx = LocalPluginCallCtx::new(None, None);
    ctx.is_aborted()
  }));
  assert_eq!(
    outcome.ok(),
    Some(true),
    "a failed CPU clock sample must fail closed"
  );
  FAIL_AT.with(|cell| cell.set(0));
  let ctx = LocalPluginCallCtx::new(None, None);
  assert!(!ctx.is_aborted(), "clock failure state must not leak");
}
