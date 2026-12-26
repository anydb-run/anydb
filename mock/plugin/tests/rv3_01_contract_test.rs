//! Regression tests for `RV3_01` contract tightening (`eval_expr`, `PluginSetBuf`, and zero-clone `with_*`).

use anydb_mock_plugin::{MockPlugin, MockPluginHost, MockPluginRegistry};
use anydb_spi_plugin::{
  PgPlugin, PluginCatalogView, PluginErr, PluginFuncDef, PluginGucDef, PluginHost, PluginManifest,
  PluginOutCol, PluginResult, PluginScope, PluginSetBuf, PluginSqlResult, PluginSqlRow,
  PluginVolatility,
};
use anydb_spi_type::{DatabaseId, Datum, OwnedDatum, SqlType, TenantId};
use hio_sync::AbortToken;

const ARG_INT4: &[SqlType] = &[SqlType::Int4];
const OUT_PAIR: &[PluginOutCol] = &[
  PluginOutCol::static_def("idx", SqlType::Int4),
  PluginOutCol::static_def("val", SqlType::Text),
];

fn expand_rows(
  arg_li: &[Datum<'_>],
  token: AbortToken,
  out: &mut PluginSetBuf,
) -> PluginResult<()> {
  if token.is_aborted() {
    return Err(PluginErr::Aborted);
  }
  let Some(Datum::Int4(cnt)) = arg_li.first() else {
    return Err(PluginErr::UnsupportedType("expected int4 count".into()));
  };
  let rows = (*cnt).max(0) as usize;
  out.reserve_rows(rows, 2);
  for idx in 0..(*cnt).max(0) {
    out.push_row_2(
      OwnedDatum::Int4(idx),
      OwnedDatum::Text(format!("row_{idx}").into_boxed_str()),
    )?;
  }
  Ok(())
}

#[test]
fn rv3_01_eval_expr_errors_on_zero_rows_or_cols_and_reuses_set_buf() -> PluginResult<()> {
  let Some(tenant) = TenantId::new(9) else {
    return Err(PluginErr::InvalidDef("non-zero tenant".into()));
  };
  let db = DatabaseId::new(3);
  let mut host = MockPluginHost::new(tenant, db);

  host.push_sql_reply(Ok(PluginSqlResult::default()));
  assert!(matches!(
    host.eval_expr("SELECT 1 WHERE false"),
    Err(PluginErr::ScriptExec(_))
  ));

  host.push_sql_reply(Ok(PluginSqlResult {
    col_name_li: Vec::new(),
    col_ty_li: Vec::new(),
    row_li: vec![PluginSqlRow {
      value_li: Vec::new(),
    }],
    affected_row_cnt: 1,
  }));
  assert!(matches!(
    host.eval_expr("SELECT /* empty cols */"),
    Err(PluginErr::ScriptExec(_))
  ));

  host.push_sql_reply(Ok(PluginSqlResult {
    col_name_li: vec!["v".into()],
    col_ty_li: vec![SqlType::Int4],
    row_li: vec![PluginSqlRow {
      value_li: vec![OwnedDatum::Null],
    }],
    affected_row_cnt: 1,
  }));
  assert_eq!(host.eval_expr("SELECT NULL::int4")?, OwnedDatum::Null);

  let plugin = MockPlugin::new(PluginManifest::static_simple(
    "set_reuse_ext",
    "1.0",
    "set buffer reuse test",
  ))
  .with_set(
    PluginFuncDef::static_set("expand_rows", ARG_INT4, SqlType::Int4, OUT_PAIR)
      .with_volatility(PluginVolatility::Volatile),
    expand_rows,
  )
  .with_guc(PluginGucDef::static_def(
    "set_reuse_ext.mode",
    "fast",
    "mode",
  ));

  let mut set_buf = PluginSetBuf::new();
  plugin.invoke_set("expand_rows", &[Datum::Int4(100)], &mut host, &mut set_buf)?;
  assert_eq!(set_buf.row_cnt(), 100);
  let cap_after_large = set_buf.cell_li.capacity();
  plugin.invoke_set("expand_rows", &[Datum::Int4(2)], &mut host, &mut set_buf)?;
  assert_eq!(set_buf.row_cnt(), 2);
  assert_eq!(set_buf.cell_li.capacity(), cap_after_large);

  let mut reg = MockPluginRegistry::new(PluginScope::new(tenant, db));
  reg.register_plugin(&plugin);
  assert_eq!(
    reg.with_manifest("SET_REUSE_EXT", |m| m.default_version.as_ref().to_owned()),
    Some(String::from("1.0"))
  );
  assert_eq!(
    reg.with_func("EXPAND_ROWS", 1, |f| f.returns_set),
    Some(true)
  );
  assert_eq!(
    reg.with_guc("set_reuse_ext.mode", str::to_owned),
    Some(String::from("fast"))
  );
  Ok(())
}
