//! C ABI fixture exercising SRF, SPI, GUC and memory-context lifecycles from SQL.

use std::fs::write;

use anydb_pg_abi::error::AbiError;
use anydb_spi_plugin::{PluginHost, PluginSetBuf};
use anydb_spi_type::OwnedDatum;

use crate::{
  common::{ContribHost, TestResult, install, need_dir, scalar, text},
  fixture_path,
};

fn borrow_args(arg_li: &[OwnedDatum]) -> Vec<anydb_spi_type::Datum<'_>> {
  arg_li.iter().map(OwnedDatum::as_datum).collect()
}

#[test]
fn c_fixture_sql_host_exercises_srf_spi_guc_and_memory_contexts() -> TestResult {
  let fixture = fixture_path::fixture_so_path().expect("compiled C fixture must be available");
  assert!(
    fixture.is_file(),
    "fixture .so missing at {}",
    fixture.display()
  );
  let Some(dir) = need_dir()? else {
    return Ok(());
  };
  let fixture_path = fixture.to_str().ok_or("fixture path is not valid UTF-8")?;
  write(
    dir.path.join("c_ext_fixture.control"),
    format!(
      "comment = 'C ABI fixture'\ndefault_version = '1.0'\nrelocatable = true\nmodule_pathname = '{fixture_path}'\n"
    ),
  )?;
  write(
    dir.path.join("c_ext_fixture--1.0.sql"),
    "
CREATE FUNCTION c_add_mul(int4, int4) RETURNS int4 AS 'MODULE_PATHNAME', 'add_mul' LANGUAGE C STRICT;
CREATE FUNCTION c_gen_squares(int4) RETURNS SETOF int4 AS 'MODULE_PATHNAME', 'gen_squares' LANGUAGE C STRICT;
CREATE FUNCTION c_spi_eval_int(text) RETURNS int4 AS 'MODULE_PATHNAME', 'spi_eval_int' LANGUAGE C STRICT;
CREATE FUNCTION c_memctx_roundtrip(int4) RETURNS int4 AS 'MODULE_PATHNAME', 'memctx_roundtrip' LANGUAGE C STRICT;
",
  )?;

  let mut host = ContribHost::new(&dir.path);
  if let Some(fixture_dir) = fixture.parent() {
    host.abi.add_search_dir(fixture_dir);
  }
  let installed = install(&mut host, &dir.path, "c_ext_fixture")?;
  assert_eq!(installed.version, "1.0");
  assert_eq!(
    host.registry.get_guc("c_ext_fixture.multiplier"),
    Some("10")
  );
  assert_eq!(host.stmt_log.len(), 4);

  host
    .exec_sql(
      "CREATE TABLE items (id int4 PRIMARY KEY, name text)",
      false,
      0,
    )
    .map_err(AbiError::from)?;
  host
    .exec_sql(
      "INSERT INTO items VALUES (1, 'a'), (2, 'b'), (3, 'c')",
      false,
      0,
    )
    .map_err(AbiError::from)?;

  assert_eq!(
    scalar(
      &mut host,
      "c_add_mul",
      2,
      &[OwnedDatum::Int4(3), OwnedDatum::Int4(4)]
    )?,
    OwnedDatum::Int4(70)
  );
  host.set_guc("c_ext_fixture.multiplier", "3");
  assert_eq!(
    scalar(
      &mut host,
      "c_add_mul",
      2,
      &[OwnedDatum::Int4(3), OwnedDatum::Int4(4)]
    )?,
    OwnedDatum::Int4(21)
  );

  let srf = host.func("c_gen_squares", 1);
  let mut square_buf = PluginSetBuf::new();
  srf
    .invoke_set(
      &borrow_args(&[OwnedDatum::Int4(4)]),
      &mut host,
      &mut square_buf,
    )
    .map_err(AbiError::from)?;
  assert_eq!(
    square_buf.to_rows(),
    vec![
      vec![OwnedDatum::Int4(1)],
      vec![OwnedDatum::Int4(4)],
      vec![OwnedDatum::Int4(9)],
      vec![OwnedDatum::Int4(16)],
    ]
  );

  let spi = host.func("c_spi_eval_int", 1);
  let count = spi
    .invoke_scalar(
      &borrow_args(&[text("SELECT count(*) FROM items")]),
      &mut host,
    )
    .map_err(AbiError::from)?;
  assert_eq!(count, OwnedDatum::Int4(3));
  assert!(
    host
      .stmt_log
      .iter()
      .any(|stmt| stmt == "SELECT count(*) FROM items"),
    "SPI subquery never reached the SQL host"
  );

  let memctx = host.func("c_memctx_roundtrip", 1);
  let ok = memctx
    .invoke_scalar(&borrow_args(&[OwnedDatum::Int4(256)]), &mut host)
    .map_err(AbiError::from)?;
  assert_eq!(ok, OwnedDatum::Int4(1));
  Ok(())
}
