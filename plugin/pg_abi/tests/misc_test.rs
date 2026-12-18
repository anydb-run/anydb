//! Cooperative cancellation and C stack-depth guards for native extensions.

use core::{
  cell::Cell,
  ffi::c_int,
  future::Future,
  pin::pin,
  ptr::read_volatile,
  task::{Context, Poll, Waker},
};
use std::{
  num::NonZeroU32,
  time::{Duration, Instant},
};

use anydb_base::{
  DatabaseId, OrgId, OwnedDatum, Result as BaseResult, SQLSTATE_QUERY_CANCELED,
  SQLSTATE_STATEMENT_TOO_COMPLEX, SqlType, TimeoutBudget, TimeoutKind,
  cpu::{CpuClock, CpuMeter},
};
use anydb_pg_abi::{AbiScope, CFuncSpec, PgAbiHost};
use anydb_plugin_spi::{LocalPluginCallCtx, PluginFuncDef, PluginRegistry, PluginVolatility};
use hio_sync::AbortSource;

thread_local! {
  static CLOCK_NS: Cell<u64> = const { Cell::new(0) };
  static CLOCK_CALL_CNT: Cell<u64> = const { Cell::new(0) };
}

struct StepClock;

impl CpuClock for StepClock {
  fn thread_ns() -> BaseResult<u64> {
    CLOCK_NS.with(|now| {
      CLOCK_CALL_CNT.with(|cnt| cnt.set(cnt.get().saturating_add(1)));
      let next = now.get().saturating_add(1_000_000);
      now.set(next);
      Ok(next)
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

unsafe extern "C" {
  /// Process-wide cooperative interrupt flag owned by the C trampoline.
  static InterruptPending: c_int;
}

/// Reads the process-wide interrupt flag shared with the C trampoline.
///
/// The test binary runs this file's only test, so no other call can mutate the
/// counter while it is observed.
fn interrupt_pending() -> c_int {
  // SAFETY: `InterruptPending` is a live `int` global exported by the C trampoline.
  unsafe { read_volatile(&raw const InterruptPending) }
}

/// Loads one no-argument fixture function returning `int4`.
fn load_probe(abi: &mut PgAbiHost, so_path: &str, symbol: &'static str) -> PluginFuncDef {
  let scope = AbiScope::new(OrgId::new(1), DatabaseId::new(1));
  let mut registry = PluginRegistry::new();
  abi
    .load_c_func(
      CFuncSpec {
        sql_name: symbol,
        mod_spec: so_path,
        link_symbol: symbol,
        arg_ty_li: Vec::new(),
        ret_ty: SqlType::Int4,
        strict: true,
        returns_set: false,
        volatility: PluginVolatility::Immutable,
        scope,
      },
      &mut registry,
    )
    .expect("load fixture probe")
}

fn fixture() -> (PgAbiHost, String) {
  let so_path = PgAbiHost::fixture_so_path().expect("compiled C fixture must be available");
  let mut abi = PgAbiHost::new();
  abi.add_search_dir(so_path.parent().expect("fixture parent directory"));
  let path = so_path.to_str().expect("fixture path is UTF-8").to_owned();
  (abi, path)
}

#[test]
fn interrupt_pending_tracks_the_host_and_returns_to_zero_after_unwinding() {
  verify_interrupt_pending_balance();
}

fn verify_interrupt_pending_balance() {
  let (mut abi, path) = fixture();
  assert_eq!(interrupt_pending(), 0, "no call frame is armed yet");

  let pending_probe = load_probe(&mut abi, &path, "interrupt_pending_probe");
  let mut host = LocalPluginCallCtx::default();
  assert_eq!(
    pending_probe
      .eval_scalar(&[], &mut host)
      .expect("a mounted host must set InterruptPending"),
    OwnedDatum::Int4(1)
  );
  assert_eq!(
    interrupt_pending(),
    0,
    "a normal return must restore InterruptPending"
  );

  let check_probe = load_probe(&mut abi, &path, "check_interrupts_probe");
  let source = AbortSource::new();
  let token = source.token();
  let mut abort_host = LocalPluginCallCtx::new(None, Some(&token));
  assert_eq!(
    check_probe
      .eval_scalar(&[], &mut abort_host)
      .expect("an un-aborted host returns normally"),
    OwnedDatum::Int4(1)
  );
  assert_eq!(
    interrupt_pending(),
    0,
    "a normal CHECK_FOR_INTERRUPTS call must restore InterruptPending"
  );

  source.abort();
  let error = check_probe
    .eval_scalar(&[], &mut abort_host)
    .expect_err("CHECK_FOR_INTERRUPTS must raise query_canceled");
  assert_eq!(error.sqlstate, SQLSTATE_QUERY_CANCELED);
  assert_eq!(
    interrupt_pending(),
    0,
    "a cancellation siglongjmp must restore InterruptPending"
  );

  let process_probe = load_probe(&mut abi, &path, "process_interrupts_probe");
  assert_eq!(
    process_probe
      .eval_scalar(&[], &mut host)
      .expect("ProcessInterrupts without an abort returns normally"),
    OwnedDatum::Int4(1)
  );
  assert_eq!(
    interrupt_pending(),
    0,
    "a normal ProcessInterrupts call must restore InterruptPending"
  );

  let error = process_probe
    .eval_scalar(&[], &mut abort_host)
    .expect_err("ProcessInterrupts must raise after abort");
  assert_eq!(error.sqlstate, SQLSTATE_QUERY_CANCELED);
  assert_eq!(
    error.message, "canceling statement due to user request",
    "user cancellation must keep its diagnostic"
  );

  let expired = TimeoutBudget::new(Some(Instant::now() - Duration::from_millis(1)), None, None);
  let mut timeout_host = LocalPluginCallCtx::default().with_budget(expired);
  let error = process_probe
    .eval_scalar(&[], &mut timeout_host)
    .expect_err("ProcessInterrupts must raise after deadline expiry");
  assert_eq!(error.sqlstate, SQLSTATE_QUERY_CANCELED);
  assert_eq!(
    error.message,
    TimeoutKind::Statement.message(),
    "expired statement budget must report the statement timeout diagnostic"
  );
  assert_eq!(
    interrupt_pending(),
    0,
    "a ProcessInterrupts siglongjmp must restore InterruptPending"
  );

  CLOCK_NS.with(|cell| cell.set(0));
  CLOCK_CALL_CNT.with(|cell| cell.set(0));
  let mut meter = CpuMeter::with_clock::<StepClock>(Some(NonZeroU32::new(1_000).unwrap()));
  let outcome = ready(meter.track(async {
    let mut local_host = LocalPluginCallCtx::default();
    process_probe.eval_scalar(&[], &mut local_host)
  }));
  assert!(
    matches!(outcome, Ok(Ok(OwnedDatum::Int4(1)))),
    "ProcessInterrupts under a live clock must return normally: {outcome:?}"
  );
  assert_eq!(
    CLOCK_CALL_CNT.with(Cell::get),
    3,
    "ProcessInterrupts must sample the CPU clock once per interrupt check"
  );

  for probe in [&check_probe, &process_probe] {
    CLOCK_NS.with(|cell| cell.set(0));
    let mut meter = CpuMeter::with_clock::<StepClock>(Some(NonZeroU32::new(1).unwrap()));
    let outcome = ready(meter.track(async {
      let mut cpu_host = LocalPluginCallCtx::default();
      probe.eval_scalar(&[], &mut cpu_host)
    }));
    let error = match outcome {
      Ok(Err(err)) => err,
      other => panic!("expected CPU cancellation, got {other:?}"),
    };
    assert_eq!(error.sqlstate, SQLSTATE_QUERY_CANCELED);
    assert!(error.message.contains("CPU"), "{error:?}");
    assert_eq!(
      interrupt_pending(),
      0,
      "a CPU limit siglongjmp must restore InterruptPending"
    );
  }

  let shallow = load_probe(&mut abi, &path, "stack_depth_ok");
  let recursive = load_probe(&mut abi, &path, "stack_depth_probe");
  assert_eq!(
    shallow
      .eval_scalar(&[], &mut host)
      .expect("a shallow C frame passes the depth check"),
    OwnedDatum::Int4(1)
  );
  assert_eq!(
    interrupt_pending(),
    0,
    "a shallow depth check must restore InterruptPending"
  );

  let error = recursive
    .eval_scalar(&[], &mut host)
    .expect_err("deep C recursion must raise statement_too_complex");
  assert_eq!(error.sqlstate, SQLSTATE_STATEMENT_TOO_COMPLEX);
  assert_eq!(
    interrupt_pending(),
    0,
    "a stack-depth siglongjmp must restore InterruptPending"
  );

  assert_eq!(
    shallow
      .eval_scalar(&[], &mut host)
      .expect("the trampoline recovers after the unwind"),
    OwnedDatum::Int4(1)
  );
  assert_eq!(
    interrupt_pending(),
    0,
    "the trampoline must stay balanced after recovering"
  );
}
