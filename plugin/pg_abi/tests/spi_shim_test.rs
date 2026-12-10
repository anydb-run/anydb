//! `SPI_execute` status codes observed through the native C fixture.

use std::borrow::Cow;

use anydb_base::{DatabaseId, OwnedDatum, SqlType, TenantId};
use anydb_pg_abi::{AbiScope, CFuncSpec, PgAbiHost};
use anydb_plugin_spi::{
  PluginHost, PluginRegistry, PluginSqlResult, PluginSqlRow, PluginVolatility, Result as SpiResult,
};

/// `SPI_execute` SELECT success status (`SPI_OK_SELECT`).
const SPI_OK_SELECT: i32 = 5;
/// `SPI_execute` INSERT success status (`SPI_OK_INSERT`).
const SPI_OK_INSERT: i32 = 7;
/// `SPI_execute` INSERT ... RETURNING success status (`SPI_OK_INSERT_RETURNING`).
const SPI_OK_INSERT_RETURNING: i32 = 11;

/// Host returning a canonical result for each fixture statement.
#[derive(Default)]
struct SpiHost;

impl PluginHost for SpiHost {
  fn exec_sql(&mut self, sql: &str, _read_only: bool, _max_row: u64) -> SpiResult<PluginSqlResult> {
    if sql.trim_start().to_ascii_lowercase().starts_with("select") {
      return Ok(PluginSqlResult {
        col_name_li: vec![String::from("n")],
        col_ty_li: vec![SqlType::Int4],
        row_li: vec![PluginSqlRow {
          value_li: vec![OwnedDatum::Int4(42)],
        }],
        affected_row_cnt: 1,
      });
    }
    Ok(PluginSqlResult::default())
  }

  fn get_guc(&self, _name: &str) -> Option<Cow<'_, str>> {
    None
  }

  fn set_guc(&mut self, _name: &str, _value: &str) -> SpiResult<()> {
    Ok(())
  }

  fn is_aborted(&self) -> bool {
    false
  }
}

fn fixture_status() -> Option<anydb_plugin_spi::PluginFuncDef> {
  let so_path = PgAbiHost::fixture_so_path()?;
  let mut abi = PgAbiHost::new();
  abi.add_search_dir(so_path.parent().expect("fixture parent directory"));
  let scope = AbiScope::new(TenantId::new(1), DatabaseId::new(1));
  let mut registry = PluginRegistry::new();
  Some(
    abi
      .load_c_func(
        CFuncSpec {
          sql_name: "c_spi_status",
          mod_spec: so_path.to_str().expect("fixture path is UTF-8"),
          link_symbol: "spi_status",
          arg_ty_li: vec![SqlType::Text],
          ret_ty: SqlType::Int4,
          strict: true,
          returns_set: false,
          volatility: PluginVolatility::Volatile,
          scope,
        },
        &mut registry,
      )
      .expect("load spi_status fixture"),
  )
}

fn status_of(sql: &str) -> Option<i32> {
  let probe = fixture_status()?;
  let mut host = SpiHost;
  let value = probe
    .eval_scalar(&[OwnedDatum::Text(sql.into())], &mut host)
    .expect("SPI_execute fixture call");
  match value {
    OwnedDatum::Int4(status) => Some(status),
    other => panic!("unexpected SPI status datum: {other:?}"),
  }
}

#[test]
fn select_statement_reports_spi_ok_select() {
  let Some(status) = status_of("SELECT 42") else {
    return;
  };
  assert_eq!(status, SPI_OK_SELECT);
}

#[test]
fn insert_statement_reports_spi_ok_insert() {
  let Some(status) = status_of("INSERT INTO t VALUES (1)") else {
    return;
  };
  assert_eq!(status, SPI_OK_INSERT);
}

#[test]
fn returning_keyword_boundaries_report_the_exact_insert_status() {
  let Some(probe) = fixture_status() else {
    return;
  };
  let mut host = SpiHost;
  // Quoted text, identifiers and comments never count, while a real trailing
  // `RETURNING` does, regardless of case or leading trivia.
  let case_li = [
    ("INSERT INTO t VALUES ('returning')", SPI_OK_INSERT),
    ("INSERT INTO t (returning_id) VALUES (1)", SPI_OK_INSERT),
    ("INSERT INTO t (\"returning\") VALUES (1)", SPI_OK_INSERT),
    (
      "INSERT INTO t VALUES (1) RETURNING id",
      SPI_OK_INSERT_RETURNING,
    ),
    (
      "insert into t values (1) returning id",
      SPI_OK_INSERT_RETURNING,
    ),
    ("-- returning\nINSERT INTO t VALUES (1)", SPI_OK_INSERT),
    ("/* returning */ INSERT INTO t VALUES (1)", SPI_OK_INSERT),
    (
      "/* outer /* returning */ still */ INSERT INTO t VALUES (1)",
      SPI_OK_INSERT,
    ),
    (
      "-- leading\nINSERT INTO t VALUES (1) RETURNING id",
      SPI_OK_INSERT_RETURNING,
    ),
    (
      "/* leading */ INSERT INTO t VALUES (1) RETURNING id",
      SPI_OK_INSERT_RETURNING,
    ),
  ];
  for (sql, want) in case_li {
    let value = probe
      .eval_scalar(&[OwnedDatum::Text(sql.into())], &mut host)
      .expect("SPI_execute fixture call");
    let OwnedDatum::Int4(status) = value else {
      panic!("unexpected SPI status datum: {value:?}");
    };
    assert_eq!(status, want, "unexpected SPI status for {sql}");
  }
}
