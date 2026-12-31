//! Cooperative cancellation and C stack-depth guards for native extensions.

pub mod fixture_path;

use core::{ffi::c_int, ptr::read_volatile};
use std::time::{Duration, Instant};

use anydb_pg_abi::{AbiScope, CFuncSpec, PgAbiHost};
use anydb_plugin_core::{
  LocalPluginCallCtx, PluginFuncDef, PluginRegistry, SQLSTATE_QUERY_CANCELED,
  SQLSTATE_STATEMENT_TOO_COMPLEX, err_sqlstate,
};
use anydb_spi_plugin::PluginVolatility;
use anydb_spi_type::{DatabaseId, OwnedDatum, SqlType, TenantId};
use hio_sync::AbortSource;

fn borrow_args(arg_li: &[OwnedDatum]) -> Vec<anydb_spi_type::Datum<'_>> {
  arg_li.iter().map(OwnedDatum::as_datum).collect()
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
  let scope = AbiScope::new(
    TenantId::new(1).expect("non-zero tenant id"),
    DatabaseId::new(1),
  );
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
  let so_path = fixture_path::fixture_so_path().expect("compiled C fixture must be available");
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
      .invoke_scalar(&borrow_args(&[]), &mut host)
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
  let mut abort_host = LocalPluginCallCtx::default().with_abort_token(token);
  assert_eq!(
    check_probe
      .invoke_scalar(&borrow_args(&[]), &mut abort_host)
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
    .invoke_scalar(&borrow_args(&[]), &mut abort_host)
    .expect_err("CHECK_FOR_INTERRUPTS must raise query_canceled");
  assert_eq!(err_sqlstate(&error), SQLSTATE_QUERY_CANCELED);
  assert_eq!(
    interrupt_pending(),
    0,
    "a cancellation siglongjmp must restore InterruptPending"
  );

  let process_probe = load_probe(&mut abi, &path, "process_interrupts_probe");
  assert_eq!(
    process_probe
      .invoke_scalar(&borrow_args(&[]), &mut host)
      .expect("ProcessInterrupts without an abort returns normally"),
    OwnedDatum::Int4(1)
  );
  assert_eq!(
    interrupt_pending(),
    0,
    "a normal ProcessInterrupts call must restore InterruptPending"
  );

  let error = process_probe
    .invoke_scalar(&borrow_args(&[]), &mut abort_host)
    .expect_err("ProcessInterrupts must raise after abort");
  assert_eq!(err_sqlstate(&error), SQLSTATE_QUERY_CANCELED);
  assert_eq!(
    error.to_string(),
    "canceling statement due to user request",
    "user cancellation must keep its diagnostic"
  );

  let expired = Instant::now() - Duration::from_millis(1);
  let mut timeout_host = LocalPluginCallCtx::default().with_deadline(expired);
  let error = process_probe
    .invoke_scalar(&borrow_args(&[]), &mut timeout_host)
    .expect_err("ProcessInterrupts must raise after deadline expiry");
  assert_eq!(err_sqlstate(&error), SQLSTATE_QUERY_CANCELED);
  assert_eq!(
    error.to_string(),
    "canceling statement due to statement timeout",
    "expired statement budget must report the statement timeout diagnostic"
  );
  assert_eq!(
    interrupt_pending(),
    0,
    "a ProcessInterrupts siglongjmp must restore InterruptPending"
  );

  let shallow = load_probe(&mut abi, &path, "stack_depth_ok");
  let recursive = load_probe(&mut abi, &path, "stack_depth_probe");
  assert_eq!(
    shallow
      .invoke_scalar(&borrow_args(&[]), &mut host)
      .expect("a shallow C frame passes the depth check"),
    OwnedDatum::Int4(1)
  );
  assert_eq!(
    interrupt_pending(),
    0,
    "a shallow depth check must restore InterruptPending"
  );

  let error = recursive
    .invoke_scalar(&borrow_args(&[]), &mut host)
    .expect_err("deep C recursion must raise statement_too_complex");
  assert_eq!(err_sqlstate(&error), SQLSTATE_STATEMENT_TOO_COMPLEX);
  assert_eq!(
    interrupt_pending(),
    0,
    "a stack-depth siglongjmp must restore InterruptPending"
  );

  assert_eq!(
    shallow
      .invoke_scalar(&borrow_args(&[]), &mut host)
      .expect("the trampoline recovers after the unwind"),
    OwnedDatum::Int4(1)
  );
  assert_eq!(
    interrupt_pending(),
    0,
    "the trampoline must stay balanced after recovering"
  );
}
