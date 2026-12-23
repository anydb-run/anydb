//! `citext` case folding/hashing and `isn` GUC/`ereport`/int8 storage tests.

use std::slice::from_ref;

use anydb_pg_abi::error::AbiError;
use anydb_plugin_core::PluginHost;
use anydb_spi_type::{OwnedDatum, SqlType};

use crate::common::{
  ContribHost, TestResult, abi_sqlstate, as_bool, as_i64, as_text, install, need_dir, scalar, text,
};

#[test]
fn citext_contrib_live_case_folding_hashing_and_types() -> TestResult {
  let Some(dir) = need_dir()? else {
    return Ok(());
  };
  let mut host = ContribHost::new(&dir.path);
  let installed = install(&mut host, &dir.path, "citext")?;
  assert_eq!(installed.version, "1.8");
  assert!(installed.type_name_li.iter().any(|name| name == "citext"));
  let citext_ty = host
    .registry
    .resolve_type("citext")
    .expect("citext type registration");
  assert!(citext_ty.case_insensitive);
  assert_eq!(citext_ty.base_ty, SqlType::Text);
  assert_eq!(citext_ty.input_func.as_deref(), Some("citextin"));

  // `citextin` / `citextout` are `LANGUAGE internal` aliases of `textin` / `textout`,
  // so citext varlena arguments are supplied directly as host `text` datums.
  let upper = text("Alice@Example.COM");
  let lower = text("alice@example.com");
  assert!(as_bool(scalar(
    &mut host,
    "citext_eq",
    2,
    &[upper.clone(), lower.clone()]
  )?));
  assert!(!as_bool(scalar(
    &mut host,
    "citext_ne",
    2,
    &[upper.clone(), lower.clone()]
  )?));
  assert_eq!(
    scalar(&mut host, "citext_cmp", 2, &[upper.clone(), lower.clone()])?,
    OwnedDatum::Int4(0)
  );
  assert!(as_bool(scalar(
    &mut host,
    "citext_lt",
    2,
    &[text("Alpha"), text("beta")]
  )?));

  let hash_a = scalar(&mut host, "citext_hash", 1, from_ref(&upper))?;
  let hash_b = scalar(&mut host, "citext_hash", 1, from_ref(&lower))?;
  assert_eq!(hash_a, hash_b);
  let hash_ext_a = scalar(
    &mut host,
    "citext_hash_extended",
    2,
    &[upper.clone(), OwnedDatum::Int8(0)],
  )?;
  let hash_ext_b = scalar(
    &mut host,
    "citext_hash_extended",
    2,
    &[lower.clone(), OwnedDatum::Int8(0)],
  )?;
  assert_eq!(hash_ext_a, hash_ext_b);

  let smaller = scalar(&mut host, "citext_smaller", 2, &[upper, lower.clone()])?;
  assert_eq!(as_text(smaller), "alice@example.com");
  let larger = scalar(&mut host, "citext_larger", 2, &[lower, text("Zed")]);
  assert!(larger.is_ok());
  Ok(())
}

#[test]
fn isn_contrib_live_guc_ereport_and_int8_storage() -> TestResult {
  let Some(dir) = need_dir()? else {
    return Ok(());
  };
  let mut host = ContribHost::new(&dir.path);
  let installed = install(&mut host, &dir.path, "isn")?;
  assert_eq!(installed.version, "1.3");
  for name in ["ean13", "isbn", "upc"] {
    assert!(installed.type_name_li.iter().any(|item| item == name));
  }
  assert!(
    host
      .stmt_log
      .iter()
      .any(|stmt| stmt.to_ascii_lowercase().starts_with("create cast"))
  );
  let ean_ty = host
    .registry
    .resolve_type("ean13")
    .expect("ean13 type registration");
  assert_eq!(ean_ty.base_ty, SqlType::Int8);
  assert_eq!(ean_ty.input_func.as_deref(), Some("ean13_in"));
  assert_eq!(host.registry.get_guc("isn.weak"), Some("off"));

  let ean = scalar(&mut host, "ean13_in", 1, &[text("9780123456786")])?;
  let ean_val = as_i64(ean.clone());
  assert_eq!(
    as_text(scalar(&mut host, "ean13_out", 1, from_ref(&ean))?),
    "978-0-12-345678-6"
  );
  assert!(as_bool(scalar(&mut host, "is_valid", 1, from_ref(&ean))?));

  let isbn = scalar(&mut host, "isbn_in", 1, &[text("123456789X")])?;
  assert_eq!(
    as_text(scalar(&mut host, "isn_out", 1, &[isbn])?),
    "1-234-56789-X"
  );

  let err = scalar(&mut host, "ean13_in", 1, &[text("9780123456780")])
    .expect_err("invalid check digit must raise ereport(ERROR)");
  assert_eq!(abi_sqlstate(err.as_ref()), "22P02");

  host.set_guc("isn.weak", "on").map_err(AbiError::from)?;
  let weak = scalar(&mut host, "ean13_in", 1, &[text("9780123456780")])?;
  assert!(!as_bool(scalar(&mut host, "is_valid", 1, from_ref(&weak))?));
  let fixed = scalar(&mut host, "make_valid", 1, &[weak])?;
  assert!(as_bool(scalar(&mut host, "is_valid", 1, &[fixed])?));
  assert!(!as_bool(scalar(
    &mut host,
    "isn_weak",
    1,
    &[OwnedDatum::Bool(false)]
  )?));
  assert!(!as_bool(scalar(&mut host, "isn_weak", 0, &[])?));
  assert_eq!(ean_val & 1, 0);
  Ok(())
}
