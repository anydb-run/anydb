//! Cooperative cancellation and C stack-depth guards for native extensions.

use anydb_base::{DatabaseId, OwnedDatum, SQLSTATE_QUERY_CANCELED, SqlType, TenantId};
use anydb_pg_abi::{AbiScope, CFuncSpec, PgAbiHost};
use anydb_pg_err::SQLSTATE_STATEMENT_TOO_COMPLEX;
use anydb_plugin_spi::{LocalPluginCallCtx, PluginFuncDef, PluginRegistry, PluginVolatility};
use hio_sync::AbortSource;

/// Loads one no-argument fixture function returning `int4`.
fn load_probe(abi: &mut PgAbiHost, so_path: &str, symbol: &'static str) -> PluginFuncDef {
  let scope = AbiScope::new(TenantId::new(1), DatabaseId::new(1));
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

fn fixture() -> Option<(PgAbiHost, String)> {
  let so_path = PgAbiHost::fixture_so_path()?;
  let mut abi = PgAbiHost::new();
  abi.add_search_dir(so_path.parent().expect("fixture parent directory"));
  let path = so_path.to_str().expect("fixture path is UTF-8").to_owned();
  Some((abi, path))
}

#[test]
fn mounted_host_sets_interrupt_pending_and_restores_it_after_the_call() {
  let Some((mut abi, path)) = fixture() else {
    return;
  };
  let probe = load_probe(&mut abi, &path, "interrupt_pending_probe");
  let mut host = LocalPluginCallCtx::default();
  assert_eq!(
    probe
      .eval_scalar(&[], &mut host)
      .expect("a mounted host must set InterruptPending"),
    OwnedDatum::Int4(1)
  );
}

#[test]
fn check_for_interrupts_observes_a_real_abort_token() {
  let Some((mut abi, path)) = fixture() else {
    return;
  };
  let probe = load_probe(&mut abi, &path, "check_interrupts_probe");
  let source = AbortSource::new();
  let token = source.token();
  let mut host = LocalPluginCallCtx::new(None, Some(&token));

  assert_eq!(
    probe
      .eval_scalar(&[], &mut host)
      .expect("an un-aborted host returns normally"),
    OwnedDatum::Int4(1)
  );

  source.abort();
  let error = probe
    .eval_scalar(&[], &mut host)
    .expect_err("CHECK_FOR_INTERRUPTS must raise query_canceled");
  assert_eq!(error.sqlstate, SQLSTATE_QUERY_CANCELED);
}

#[test]
fn process_interrupts_queries_the_active_host() {
  let Some((mut abi, path)) = fixture() else {
    return;
  };
  let probe = load_probe(&mut abi, &path, "process_interrupts_probe");
  let source = AbortSource::new();
  let token = source.token();
  let mut host = LocalPluginCallCtx::new(None, Some(&token));

  assert_eq!(
    probe
      .eval_scalar(&[], &mut host)
      .expect("ProcessInterrupts without an abort returns normally"),
    OwnedDatum::Int4(1)
  );

  source.abort();
  let error = probe
    .eval_scalar(&[], &mut host)
    .expect_err("ProcessInterrupts must raise after abort");
  assert_eq!(error.sqlstate, SQLSTATE_QUERY_CANCELED);
}

#[test]
fn runaway_c_recursion_hits_the_stack_depth_limit() {
  let Some((mut abi, path)) = fixture() else {
    return;
  };
  let shallow = load_probe(&mut abi, &path, "stack_depth_ok");
  let recursive = load_probe(&mut abi, &path, "stack_depth_probe");
  let mut host = LocalPluginCallCtx::default();

  assert_eq!(
    shallow
      .eval_scalar(&[], &mut host)
      .expect("a shallow C frame passes the depth check"),
    OwnedDatum::Int4(1)
  );

  let error = recursive
    .eval_scalar(&[], &mut host)
    .expect_err("deep C recursion must raise statement_too_complex");
  assert_eq!(error.sqlstate, SQLSTATE_STATEMENT_TOO_COMPLEX);

  assert_eq!(
    shallow
      .eval_scalar(&[], &mut host)
      .expect("the trampoline recovers after the unwind"),
    OwnedDatum::Int4(1)
  );
}
