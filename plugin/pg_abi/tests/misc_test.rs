//! Cooperative interrupt delivery for native C extensions.

use anydb_base::{DatabaseId, OwnedDatum, SQLSTATE_QUERY_CANCELED, SqlType, TenantId};
use anydb_pg_abi::{
  AbiScope, CFuncSpec, PgAbiHost, clear_interrupt, interrupt_pending, request_interrupt,
};
use anydb_plugin_spi::{LocalPluginCallCtx, PluginRegistry, PluginVolatility};

#[test]
fn interrupt_latch_round_trips_on_one_core() {
  clear_interrupt();
  assert!(!interrupt_pending());
  request_interrupt();
  assert!(interrupt_pending());
  clear_interrupt();
  assert!(!interrupt_pending());
}

#[test]
fn pending_interrupt_raises_query_canceled_from_c_code() {
  let Some(so_path) = PgAbiHost::fixture_so_path() else {
    return;
  };
  let so_path_str = so_path.to_str().expect("fixture path is UTF-8");
  let scope = AbiScope::new(TenantId::new(1), DatabaseId::new(1));
  let mut abi = PgAbiHost::new();
  abi.add_search_dir(so_path.parent().expect("fixture parent directory"));
  let mut registry = PluginRegistry::new();
  let probe = abi
    .load_c_func(
      CFuncSpec {
        sql_name: "c_process_interrupts",
        mod_spec: so_path_str,
        link_symbol: "process_interrupts_probe",
        arg_ty_li: Vec::new(),
        ret_ty: SqlType::Int4,
        strict: true,
        returns_set: false,
        volatility: PluginVolatility::Immutable,
        scope,
      },
      &mut registry,
    )
    .expect("load interrupt fixture");
  let mut host = LocalPluginCallCtx::default();

  clear_interrupt();
  assert_eq!(
    probe
      .eval_scalar(&[], &mut host)
      .expect("no pending interrupt returns normally"),
    OwnedDatum::Int4(1)
  );

  request_interrupt();
  let error = probe
    .eval_scalar(&[], &mut host)
    .expect_err("a pending interrupt must abort the C call");
  assert_eq!(error.sqlstate, SQLSTATE_QUERY_CANCELED);
  assert!(!interrupt_pending(), "raising clears the pending latch");
  assert_eq!(
    probe
      .eval_scalar(&[], &mut host)
      .expect("the next call runs normally"),
    OwnedDatum::Int4(1)
  );
}
