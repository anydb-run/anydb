//! System-function registration for shared advisory locks and notification.

use anydb_base::RoleId;
use anydb_expr::{ExprId, ExprNode, FuncId};
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{Error, PlanIr, RoleContext, SchemaSnapshot};
use anydb_spi_type::SqlType;

use crate::support::{ctx, out_type};

fn bind(sql: &str) -> Result<PlanIr, Error> {
  let schema = SchemaSnapshot::from_ddl("CREATE TABLE public.t (id int8);")?;
  bind_sql(&schema, ctx(), RoleContext::role(RoleId::new(1)), sql)
}

fn sys_call(plan: &PlanIr, name: &str) -> bool {
  plan.expr_node_li.iter().enumerate().any(|(index, node)| {
    matches!(node, ExprNode::FuncCall { id, .. } if *id == FuncId::ExtFunc)
      && plan.func_name(ExprId(u32::try_from(index).unwrap_or(u32::MAX))) == Some(name)
  })
}

#[test]
fn shared_advisory_and_listening_channel_functions_bind() -> Result<(), Error> {
  for (sql, name) in [
    (
      "SELECT pg_advisory_lock_shared(1)",
      "pg_advisory_lock_shared",
    ),
    (
      "SELECT pg_try_advisory_lock_shared(1, 2)",
      "pg_try_advisory_lock_shared",
    ),
    (
      "SELECT pg_advisory_xact_lock_shared(1)",
      "pg_advisory_xact_lock_shared",
    ),
    (
      "SELECT pg_try_advisory_xact_lock_shared(1)",
      "pg_try_advisory_xact_lock_shared",
    ),
    (
      "SELECT pg_advisory_unlock_shared(1)",
      "pg_advisory_unlock_shared",
    ),
    ("SELECT pg_listening_channels()", "pg_listening_channels"),
  ] {
    let plan = bind(sql)?;
    assert!(sys_call(&plan, name), "{name}");
  }
  Ok(())
}

#[test]
fn has_column_privilege_binds_three_and_four_arities() -> Result<(), Error> {
  for sql in [
    "SELECT has_column_privilege('t', 'id', 'SELECT')",
    "SELECT has_column_privilege('alice', 't', 'id', 'SELECT')",
    "SELECT has_column_privilege(table => 't', column => 'id', privilege => 'SELECT')",
    "SELECT has_column_privilege(user => 'alice', table => 't', column => 'id', privilege => 'SELECT')",
  ] {
    let plan = bind(sql)?;
    assert!(sys_call(&plan, "has_column_privilege"), "{sql}");
  }
  Ok(())
}

#[test]
fn newly_wired_pg_catalog_functions_bind_with_expected_types() -> Result<(), Error> {
  for (sql, name, expected_ty) in [
    (
      "SELECT pg_relation_filenode('t')",
      "pg_relation_filenode",
      SqlType::Oid,
    ),
    (
      "SELECT pg_get_statisticsobjdef(0)",
      "pg_get_statisticsobjdef",
      SqlType::Text,
    ),
    (
      "SELECT pg_indexes_size('t')",
      "pg_indexes_size",
      SqlType::Int8,
    ),
    ("SELECT to_regtype('int4')", "to_regtype", SqlType::Regtype),
    (
      "SELECT to_regtype(str => 'text')",
      "to_regtype",
      SqlType::Regtype,
    ),
    (
      "SELECT to_regproc('version')",
      "to_regproc",
      SqlType::Regproc,
    ),
    (
      "SELECT to_regprocedure('version()')",
      "to_regprocedure",
      SqlType::Regprocedure,
    ),
    (
      "SELECT to_regprocedure('version()')::oid",
      "to_regprocedure",
      SqlType::Oid,
    ),
    (
      "SELECT to_regprocedure('version()')::text",
      "to_regprocedure",
      SqlType::Text,
    ),
    (
      "SELECT format('%s', to_regprocedure('version()'))",
      "format",
      SqlType::Text,
    ),
    ("SELECT to_regrole('alice')", "to_regrole", SqlType::Regrole),
    (
      "SELECT to_regnamespace('public')",
      "to_regnamespace",
      SqlType::Regnamespace,
    ),
    (
      "SELECT pg_my_temp_schema()",
      "pg_my_temp_schema",
      SqlType::Oid,
    ),
  ] {
    let plan = bind(sql)?;
    assert!(sys_call(&plan, name), "{sql}");
    assert_eq!(out_type(&plan, 0), Some(expected_ty), "{sql}");
  }
  Ok(())
}

#[test]
fn niladic_keywords_bind_without_parens_and_regular_funcs_require_parens() -> Result<(), Error> {
  let plan =
    bind("SELECT current_catalog, current_schema, current_user, session_user, current_role, user")?;
  assert_eq!(plan.output_li.len(), 6);

  for bare_sql in [
    "SELECT version",
    "SELECT current_database",
    "SELECT current_org",
    "SELECT pg_backend_pid",
    "SELECT pg_is_in_recovery",
  ] {
    let err = bind(bare_sql).expect_err(bare_sql);
    assert!(
      matches!(err, Error::UndefinedColumn { .. }),
      "expected UndefinedColumn for {bare_sql}, got {err:?}"
    );
  }

  let with_parens = bind(
    "SELECT version(), current_database(), current_org(), pg_backend_pid(), pg_is_in_recovery()",
  )?;
  assert_eq!(with_parens.output_li.len(), 5);
  Ok(())
}
