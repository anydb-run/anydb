//! `ltree` module load and live `fmgr` / `varlena` / binary I/O behaviour.

use std::slice::from_ref;

use anydb_pg_abi::{PgAbiHost, UPSTREAM_EXT_NAME_LI};
use anydb_plugin_core::PluginRegistry;
use anydb_spi_type::{OwnedDatum, SqlType};

use crate::common::{
  ContribHost, TestResult, abi_sqlstate, as_bool, as_bytea, as_text, install, need_dir, scalar,
  text,
};

#[test]
fn upstream_modules_compile_and_load() -> TestResult {
  let Some(dir) = need_dir()? else {
    return Ok(());
  };
  let mut abi = PgAbiHost::new();
  abi.add_search_dir(&dir.path);
  let mut registry = PluginRegistry::new();
  for name in UPSTREAM_EXT_NAME_LI {
    let so_path = dir.path.join(format!("{name}.so"));
    assert!(so_path.is_file(), "missing {name}.so");
    let lib = abi.open_library(so_path.to_str().ok_or("utf8")?, &mut registry)?;
    assert!(
      lib.pg_major() >= 1900,
      "module `{name}` reported PostgreSQL major {}",
      lib.pg_major()
    );
  }
  Ok(())
}

#[test]
fn ltree_contrib_live_fmgr_varlena_binary_io_and_errors() -> TestResult {
  let Some(dir) = need_dir()? else {
    return Ok(());
  };
  let mut host = ContribHost::new(&dir.path);
  let installed = install(&mut host, &dir.path, "ltree")?;
  assert_eq!(installed.version, "1.3");
  assert!(installed.type_name_li.iter().any(|name| name == "ltree"));
  assert!(installed.type_name_li.iter().any(|name| name == "lquery"));
  let ltree_ty = host
    .registry
    .resolve_type("ltree")
    .expect("ltree type registration");
  assert_eq!(ltree_ty.base_ty, SqlType::Text);
  assert_eq!(ltree_ty.input_func.as_deref(), Some("ltree_in"));
  assert!(
    installed
      .type_name_li
      .iter()
      .any(|name| name == "ltxtquery")
  );
  // Operator classes and operators from the real script must have reached the host.
  assert!(host.stmt_log.iter().any(|stmt| {
    stmt
      .to_ascii_lowercase()
      .starts_with("create operator class")
  }));
  assert!(
    host
      .stmt_log
      .iter()
      .any(|stmt| stmt.to_ascii_lowercase().starts_with("create operator "))
  );

  let root = scalar(&mut host, "ltree_in", 1, &[text("Top.Science.Astronomy")])?;
  let root_bytes = as_bytea(root.clone());
  assert!(!root_bytes.is_empty());
  // An `lquery` label with the `@` modifier matches case-insensitively via `pg_strfold`.
  let mixed_case = scalar(&mut host, "ltree_in", 1, &[text("Top")])?;
  let folded_query = scalar(&mut host, "lquery_in", 1, &[text("top@")])?;
  assert!(as_bool(scalar(
    &mut host,
    "ltq_regex",
    2,
    &[mixed_case, folded_query]
  )?));
  assert_eq!(
    scalar(&mut host, "nlevel", 1, from_ref(&root))?,
    OwnedDatum::Int4(3)
  );
  assert_eq!(
    as_text(scalar(&mut host, "ltree_out", 1, from_ref(&root))?),
    "Top.Science.Astronomy"
  );

  let sub = scalar(
    &mut host,
    "subltree",
    3,
    &[root.clone(), OwnedDatum::Int4(1), OwnedDatum::Int4(2)],
  )?;
  assert_eq!(
    as_text(scalar(&mut host, "ltree_out", 1, &[sub])?),
    "Science"
  );

  let physics = scalar(&mut host, "ltree_in", 1, &[text("Top.Science.Physics")])?;
  assert!(as_bool(scalar(
    &mut host,
    "ltree_eq",
    2,
    &[root.clone(), root.clone()]
  )?));
  let child = scalar(&mut host, "ltree_in", 1, &[text("Physics")])?;
  let joined = scalar(&mut host, "ltree_addltree", 2, &[root.clone(), child])?;
  assert_eq!(
    as_text(scalar(&mut host, "ltree_out", 1, &[joined])?),
    "Top.Science.Astronomy.Physics"
  );
  let science = scalar(&mut host, "ltree_in", 1, &[text("Top.Science")])?;
  assert!(as_bool(scalar(
    &mut host,
    "ltree_isparent",
    2,
    &[science, root.clone()]
  )?));

  let common = scalar(&mut host, "lca", 2, &[root.clone(), physics])?;
  assert_eq!(
    as_text(scalar(&mut host, "ltree_out", 1, &[common])?),
    "Top.Science"
  );

  let hash_a = scalar(&mut host, "hash_ltree", 1, from_ref(&root))?;
  let duplicate = scalar(&mut host, "ltree_in", 1, &[text("Top.Science.Astronomy")])?;
  let hash_b = scalar(&mut host, "hash_ltree", 1, &[duplicate])?;
  assert_eq!(hash_a, hash_b);
  let extended = scalar(
    &mut host,
    "hash_ltree_extended",
    2,
    &[root.clone(), OwnedDatum::Int8(7)],
  )?;
  assert!(matches!(extended, OwnedDatum::Int8(_)));

  let query = scalar(&mut host, "lquery_in", 1, &[text("Top.Science.Astronomy")])?;
  assert!(as_bool(scalar(
    &mut host,
    "ltq_regex",
    2,
    &[root.clone(), query]
  )?));
  let miss = scalar(&mut host, "lquery_in", 1, &[text("Top.Other")])?;
  assert!(!as_bool(scalar(
    &mut host,
    "ltq_regex",
    2,
    &[root.clone(), miss]
  )?));

  let txt_query = scalar(&mut host, "ltxtq_in", 1, &[text("Top & Science")])?;
  assert!(as_bool(scalar(
    &mut host,
    "ltxtq_exec",
    2,
    &[root.clone(), txt_query]
  )?));

  let wire = as_bytea(scalar(&mut host, "ltree_send", 1, from_ref(&root))?);
  assert!(wire.len() > 8);

  let err = scalar(&mut host, "ltree_in", 1, &[text("Top..Science")])
    .expect_err("invalid ltree literal must raise ereport(ERROR)");
  assert_eq!(abi_sqlstate(err.as_ref()), "42601");
  Ok(())
}
