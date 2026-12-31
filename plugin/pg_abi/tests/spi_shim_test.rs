//! `SPI_execute` status codes observed through the native C fixture.

pub mod fixture_path;

use std::borrow::Cow;

use anydb_pg_abi::{AbiScope, CFuncSpec, PgAbiHost};
use anydb_plugin_core::{PluginFuncDef, PluginRegistry};
use anydb_spi_plugin::{
  PluginHost, PluginResult as SpiResult, PluginScope, PluginSqlResult, PluginSqlRow,
  PluginVolatility,
};
use anydb_spi_type::{DatabaseId, OwnedDatum, SqlType, TenantId};
use hio_sync::{AbortSource, AbortToken};

fn borrow_args(arg_li: &[OwnedDatum]) -> Vec<anydb_spi_type::Datum<'_>> {
  arg_li.iter().map(OwnedDatum::as_datum).collect()
}

/// `SPI_execute` SELECT success status (`SPI_OK_SELECT`).
const SPI_OK_SELECT: i32 = 5;
/// `SPI_execute` INSERT success status (`SPI_OK_INSERT`).
const SPI_OK_INSERT: i32 = 7;
/// `SPI_execute` INSERT ... RETURNING success status (`SPI_OK_INSERT_RETURNING`).
const SPI_OK_INSERT_RETURNING: i32 = 11;

/// Host returning a canonical result for each fixture statement.
struct SpiHost;

impl PluginHost for SpiHost {
  fn tenant_id(&self) -> TenantId {
    TenantId::new(1).expect("non-zero tenant id")
  }

  fn db_id(&self) -> DatabaseId {
    DatabaseId::new(1)
  }

  fn scope(&self) -> PluginScope {
    PluginScope::new(self.tenant_id(), self.db_id())
  }

  fn exec_sql(&mut self, sql: &str, _read_only: bool, _max_row: u64) -> SpiResult<PluginSqlResult> {
    if sql.trim_start().to_ascii_lowercase().starts_with("select") {
      return Ok(PluginSqlResult {
        col_name_li: vec![Box::from("n")],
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

  fn set_guc(&mut self, _name: &str, _value: &str) {}

  fn abort_token(&self) -> AbortToken {
    AbortSource::new().token()
  }
}

fn fixture_status() -> PluginFuncDef {
  let so_path = fixture_path::fixture_so_path().expect("compiled C fixture must be available");
  let mut abi = PgAbiHost::new();
  abi.add_search_dir(so_path.parent().expect("fixture parent directory"));
  let scope = AbiScope::new(
    TenantId::new(1).expect("non-zero tenant id"),
    DatabaseId::new(1),
  );
  let mut registry = PluginRegistry::new();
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
    .expect("load spi_status fixture")
}

fn status_of(sql: &str) -> i32 {
  let probe = fixture_status();
  let mut host = SpiHost;
  let value = probe
    .invoke_scalar(&borrow_args(&[OwnedDatum::Text(sql.into())]), &mut host)
    .expect("SPI_execute fixture call");
  match value {
    OwnedDatum::Int4(status) => status,
    other => panic!("unexpected SPI status datum: {other:?}"),
  }
}

#[test]
fn select_statement_reports_spi_ok_select() {
  let status = status_of("SELECT 42");
  assert_eq!(status, SPI_OK_SELECT);
}

#[test]
fn insert_statement_reports_spi_ok_insert() {
  let status = status_of("INSERT INTO t VALUES (1)");
  assert_eq!(status, SPI_OK_INSERT);
}

#[test]
fn returning_keyword_boundaries_report_the_exact_insert_status() {
  let probe = fixture_status();
  let mut host = SpiHost;
  // Quoted text, identifiers and comments never count, while a real trailing
  // `RETURNING` does, regardless of case or leading trivia.
  let case_li = [
    ("INSERT INTO t VALUES ('returning')", SPI_OK_INSERT),
    ("INSERT INTO t (returning_id) VALUES (1)", SPI_OK_INSERT),
    ("INSERT INTO t (\"returning\") VALUES (1)", SPI_OK_INSERT),
    (
      "INSERT INTO t VALUES ($tag$ returning $tag$)",
      SPI_OK_INSERT,
    ),
    ("INSERT INTO t VALUES ($$returning$$)", SPI_OK_INSERT),
    ("INSERT INTO t VALUES (E'it\\'s returning')", SPI_OK_INSERT),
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
      .invoke_scalar(&borrow_args(&[OwnedDatum::Text(sql.into())]), &mut host)
      .expect("SPI_execute fixture call");
    let OwnedDatum::Int4(status) = value else {
      panic!("unexpected SPI status datum: {value:?}");
    };
    assert_eq!(status, want, "unexpected SPI status for {sql}");
  }
}
