//! Tests for `GV4_100`: SPI abort reporting for an expired statement timeout.

pub mod fixture_path;

use std::borrow::Cow;

use anydb_pg_abi::{AbiScope, CFuncSpec, PgAbiHost};
use anydb_plugin_core::{PluginFuncDef, PluginRegistry, SQLSTATE_QUERY_CANCELED, err_sqlstate};
use anydb_spi_plugin::{
  PluginHost, PluginResult as SpiResult, PluginScope, PluginSqlResult, PluginVolatility,
};
use anydb_spi_type::{DatabaseId, OwnedDatum, SqlType, TenantId};
use hio_sync::{AbortSource, AbortToken};

fn borrow_args(arg_li: &[OwnedDatum]) -> Vec<anydb_spi_type::Datum<'_>> {
  arg_li.iter().map(OwnedDatum::as_datum).collect()
}

/// Host whose deadline expired while its abort token was never raised.
struct TimedOutHost {
  token: AbortToken,
}

impl PluginHost for TimedOutHost {
  fn tenant_id(&self) -> TenantId {
    TenantId::new(1).expect("non-zero tenant id")
  }

  fn db_id(&self) -> DatabaseId {
    DatabaseId::new(1)
  }

  fn scope(&self) -> PluginScope {
    PluginScope::new(self.tenant_id(), self.db_id())
  }

  fn exec_sql(
    &mut self,
    _sql: &str,
    _read_only: bool,
    _max_row: u64,
  ) -> SpiResult<PluginSqlResult> {
    Ok(PluginSqlResult::default())
  }

  fn get_guc(&self, _name: &str) -> Option<Cow<'_, str>> {
    None
  }

  fn set_guc(&mut self, _name: &str, _value: &str) {}

  fn abort_token(&self) -> AbortToken {
    self.token.clone()
  }

  fn is_aborted(&self) -> bool {
    true
  }
}

/// Loads the no-argument `CHECK_FOR_INTERRUPTS` fixture probe returning `int4`.
fn load_probe(abi: &mut PgAbiHost, so_path: &str) -> PluginFuncDef {
  let scope = AbiScope::new(
    TenantId::new(1).expect("non-zero tenant id"),
    DatabaseId::new(1),
  );
  let mut registry = PluginRegistry::new();
  abi
    .load_c_func(
      CFuncSpec {
        sql_name: "check_interrupts_probe",
        mod_spec: so_path,
        link_symbol: "check_interrupts_probe",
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

#[test]
fn expired_deadline_reports_statement_timeout_through_spi_shim() {
  let so_path = fixture_path::fixture_so_path().expect("compiled C fixture must be available");
  let mut abi = PgAbiHost::new();
  abi.add_search_dir(so_path.parent().expect("fixture parent directory"));
  let path = so_path.to_str().expect("fixture path is UTF-8").to_owned();
  let probe = load_probe(&mut abi, &path);
  let mut host = TimedOutHost {
    token: AbortSource::new().token(),
  };
  let error = probe
    .invoke_scalar(&borrow_args(&[]), &mut host)
    .expect_err("an expired deadline must raise query_canceled");
  assert_eq!(err_sqlstate(&error), SQLSTATE_QUERY_CANCELED);
  assert_eq!(
    error.to_string(),
    "canceling statement due to statement timeout",
    "expired statement budget must report the statement timeout diagnostic"
  );
}
