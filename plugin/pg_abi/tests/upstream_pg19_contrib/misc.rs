//! `uuid-ossp`, `earthdistance`, `btree_gin` and `pg_stat_statements` live tests.

use anydb_pg_abi::{CFuncSpec, error::AbiError};
use anydb_spi_plugin::{PluginSetBuf, PluginVolatility};
use anydb_spi_type::{OwnedDatum, SqlType};

use crate::common::{
  ContribHost, TestResult, abi_sqlstate, as_bool, as_bytea, install, need_dir, scalar, test_scope,
  text, uuid_text,
};

fn borrow_args(arg_li: &[OwnedDatum]) -> Vec<anydb_spi_type::Datum<'_>> {
  arg_li.iter().map(OwnedDatum::as_datum).collect()
}

#[test]
fn uuid_ossp_contrib_live_md5_sha1_cryptohash() -> TestResult {
  let Some(dir) = need_dir()? else {
    return Ok(());
  };
  let mut host = ContribHost::new(&dir.path);
  let installed = install(&mut host, &dir.path, "uuid-ossp")?;
  assert_eq!(installed.version, "1.1");

  // The ABI host carries fixed 16-byte `uuid` values as `bytea` payloads because
  // `OwnedDatum` has no raw UUID constructor outside its own crate.
  let nil = as_bytea(scalar(&mut host, "uuid_nil", 0, &[])?);
  assert_eq!(nil, vec![0u8; 16]);

  let ns = scalar(&mut host, "uuid_ns_dns", 0, &[])?;
  assert_eq!(
    uuid_text(&as_bytea(ns.clone())),
    "6ba7b810-9dad-11d1-80b4-00c04fd430c8"
  );

  let v3 = scalar(
    &mut host,
    "uuid_generate_v3",
    2,
    &[ns.clone(), text("www.widgets.com")],
  )?;
  assert_eq!(
    uuid_text(&as_bytea(v3)),
    "3d813cbb-47fb-32ba-91df-831e1593ac29"
  );

  let v5 = scalar(
    &mut host,
    "uuid_generate_v5",
    2,
    &[ns, text("www.widgets.com")],
  )?;
  assert_eq!(
    uuid_text(&as_bytea(v5)),
    "21f7f8de-8051-5b89-8680-0195ef798b6a"
  );

  let bytes = as_bytea(scalar(&mut host, "uuid_generate_v4", 0, &[])?);
  assert_eq!(bytes[6] >> 4, 4);
  assert_eq!(bytes[8] >> 6, 2);
  Ok(())
}

#[test]
fn earthdistance_contrib_live_point_and_math() -> TestResult {
  let Some(dir) = need_dir()? else {
    return Ok(());
  };
  let so_path = dir.path.join("earthdistance.so");
  assert!(so_path.is_file(), "earthdistance.so missing");
  let mut host = ContribHost::new(&dir.path);
  let geo = host.abi.load_c_func(
    CFuncSpec {
      sql_name: "geo_distance",
      mod_spec: so_path.to_str().ok_or("earthdistance path is not UTF-8")?,
      link_symbol: "geo_distance",
      arg_ty_li: vec![SqlType::Point, SqlType::Point],
      ret_ty: SqlType::Float8,
      strict: true,
      returns_set: false,
      volatility: PluginVolatility::Immutable,
      scope: test_scope(),
    },
    &mut host.registry,
  )?;
  let same = geo
    .invoke_scalar(&borrow_args(&[text("(0,0)"), text("(0,0)")]), &mut host)
    .map_err(AbiError::from)?;
  assert_eq!(same, OwnedDatum::Float8(0.0));
  let one_degree = geo
    .invoke_scalar(&borrow_args(&[text("(0,0)"), text("(0,1)")]), &mut host)
    .map_err(AbiError::from)?;
  let OwnedDatum::Float8(miles) = one_degree else {
    panic!("geo_distance must return float8");
  };
  assert!((miles - 69.093).abs() < 0.01, "miles={miles}");
  Ok(())
}

#[test]
fn btree_gin_contrib_live_operator_classes_and_consistency() -> TestResult {
  let Some(dir) = need_dir()? else {
    return Ok(());
  };
  let mut host = ContribHost::new(&dir.path);
  let installed = install(&mut host, &dir.path, "btree_gin")?;
  assert_eq!(installed.version, "1.4");
  assert!(
    host.stmt_log.iter().any(|stmt| stmt
      .to_ascii_lowercase()
      .starts_with("create operator class")),
    "btree_gin install script never declared its GIN operator classes"
  );

  let so_path = dir.path.join("btree_gin.so");
  let consistent = host.abi.load_c_func(
    CFuncSpec {
      sql_name: "gin_btree_consistent",
      mod_spec: so_path.to_str().ok_or("btree_gin path is not UTF-8")?,
      link_symbol: "gin_btree_consistent",
      arg_ty_li: vec![
        SqlType::Internal,
        SqlType::Int2,
        SqlType::Text,
        SqlType::Int4,
        SqlType::Internal,
        SqlType::Internal,
      ],
      ret_ty: SqlType::Bool,
      strict: false,
      returns_set: false,
      volatility: PluginVolatility::Immutable,
      scope: test_scope(),
    },
    &mut host.registry,
  )?;
  let recheck = consistent
    .invoke_scalar(
      &borrow_args(&[
        text(""),
        OwnedDatum::Int2(0),
        text(""),
        OwnedDatum::Int4(0),
        text(""),
        text(""),
      ]),
      &mut host,
    )
    .map_err(AbiError::from)?;
  assert!(as_bool(recheck));
  Ok(())
}

#[test]
fn pg_stat_statements_contrib_live_load_guc_and_preload_error() -> TestResult {
  let Some(dir) = need_dir()? else {
    return Ok(());
  };
  let mut host = ContribHost::new(&dir.path);
  let installed = install(&mut host, &dir.path, "pg_stat_statements")?;
  assert_eq!(installed.version, "1.13");
  assert!(
    host
      .stmt_log
      .iter()
      .any(|stmt| stmt.to_ascii_lowercase().starts_with("create view")),
    "pg_stat_statements install script never declared its view"
  );
  assert!(
    host
      .stmt_log
      .iter()
      .any(|stmt| stmt.to_ascii_lowercase().contains("drop view")),
    "pg_stat_statements upgrade chain never executed its DROP VIEW"
  );

  let so_path = dir.path.join("pg_stat_statements.so");
  let reset = host.abi.load_c_func(
    CFuncSpec {
      sql_name: "pg_stat_statements_reset",
      mod_spec: so_path
        .to_str()
        .ok_or("pg_stat_statements path is not UTF-8")?,
      link_symbol: "pg_stat_statements_reset",
      arg_ty_li: Vec::new(),
      ret_ty: SqlType::Void,
      strict: false,
      returns_set: false,
      volatility: PluginVolatility::Volatile,
      scope: test_scope(),
    },
    &mut host.registry,
  )?;
  let err = reset
    .invoke_scalar(&borrow_args(&[]), &mut host)
    .map_err(AbiError::from)
    .expect_err("pg_stat_statements must reject calls without shared preload");
  assert_eq!(abi_sqlstate(&err), "55000");
  assert!(
    format!("{err}").contains("shared_preload_libraries"),
    "unexpected error: {err}"
  );

  // The real set-returning entry point is loaded too; it must fail the same way
  // before materializing any tuples.
  let stats = host.abi.load_c_func(
    CFuncSpec {
      sql_name: "pg_stat_statements",
      mod_spec: so_path
        .to_str()
        .ok_or("pg_stat_statements path is not UTF-8")?,
      link_symbol: "pg_stat_statements_1_13",
      arg_ty_li: vec![SqlType::Bool],
      ret_ty: SqlType::Text,
      strict: true,
      returns_set: true,
      volatility: PluginVolatility::Volatile,
      scope: test_scope(),
    },
    &mut host.registry,
  )?;
  let mut stats_buf = PluginSetBuf::new();
  let srf_err = stats
    .invoke_set(
      &borrow_args(&[OwnedDatum::Bool(true)]),
      &mut host,
      &mut stats_buf,
    )
    .map_err(AbiError::from)
    .expect_err("pg_stat_statements SRF must reject calls without shared preload");
  assert_eq!(abi_sqlstate(&srf_err), "55000");
  Ok(())
}
