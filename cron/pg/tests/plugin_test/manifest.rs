//! Canonical `pg_cron` 1.6 manifest and function signature checks.

use std::{borrow::Cow, error::Error};

use anydb_pg_cron::{JOB_RUN_DETAILS_VIEW_COL_LI, JOB_VIEW_COL_LI, PgCronPlugin};
use anydb_spi_plugin::{PgPlugin, PluginFuncDef};
use anydb_spi_type::SqlType;

use super::support::{TestResult, fail};

fn find_def<'a>(
  plugin: &'a PgCronPlugin,
  name: &str,
  arg_ty_li: &[SqlType],
) -> Result<&'a PluginFuncDef, Box<dyn Error>> {
  plugin
    .func_li()
    .iter()
    .find(|def| def.name.as_ref() == name && def.arg_ty_li.as_ref() == arg_ty_li)
    .ok_or_else(|| fail(format!("missing function {name} {arg_ty_li:?}")))
}

fn assert_strict(
  plugin: &PgCronPlugin,
  name: &str,
  arg_ty_li: &[SqlType],
  ret_ty: SqlType,
  strict: bool,
) -> TestResult {
  let def = find_def(plugin, name, arg_ty_li)?;
  assert_eq!(def.strict, strict, "{name} strict flag");
  assert_eq!(def.ret_ty, ret_ty, "{name} return type");
  Ok(())
}

#[test]
fn manifest_and_canonical_signatures_match_pg_cron_1_6() -> TestResult {
  let plugin = PgCronPlugin::new();
  let manifest = plugin.manifest();
  assert_eq!(manifest.name.as_ref(), "pg_cron");
  assert_eq!(manifest.default_version.as_ref(), "1.6");
  assert_eq!(manifest.comment.as_ref(), "Job scheduler for PostgreSQL");
  assert!(!manifest.relocatable);
  assert!(manifest.superuser);
  assert_eq!(manifest.schema.as_ref().map(Cow::as_ref), Some("cron"));

  // The official 1.6 overloads, including their STRICT flags.
  assert_strict(
    &plugin,
    "schedule",
    &[SqlType::Text, SqlType::Text],
    SqlType::Int8,
    true,
  )?;
  assert_strict(
    &plugin,
    "schedule",
    &[SqlType::Text, SqlType::Text, SqlType::Text],
    SqlType::Int8,
    false,
  )?;
  assert_strict(
    &plugin,
    "schedule_in_database",
    &[
      SqlType::Text,
      SqlType::Text,
      SqlType::Text,
      SqlType::Text,
      SqlType::Text,
      SqlType::Bool,
    ],
    SqlType::Int8,
    false,
  )?;
  assert_strict(&plugin, "unschedule", &[SqlType::Int8], SqlType::Bool, true)?;
  assert_strict(&plugin, "unschedule", &[SqlType::Text], SqlType::Bool, true)?;
  assert_strict(
    &plugin,
    "alter_job",
    &[
      SqlType::Int8,
      SqlType::Text,
      SqlType::Text,
      SqlType::Text,
      SqlType::Text,
      SqlType::Bool,
    ],
    SqlType::Void,
    false,
  )?;

  assert_eq!(JOB_VIEW_COL_LI.len(), 9);
  assert_eq!(JOB_RUN_DETAILS_VIEW_COL_LI.len(), 10);
  Ok(())
}
