//! Fail-closed validation for parameter limits, `VALUES`, `unnest`,
//! `greatest`/`least`, and polymorphic built-in/plugin output types.

use anydb_base::{DatabaseId, RoleId, SchemaId, TableId};
use anydb_catalog::{DatabaseMeta, EnumTypeMeta};
use anydb_expr::FuncId;
use anydb_pg_binder::{Binder, SchemaSnapshotExt, bind_sql};
use anydb_plan::{
  CatalogView, Error, PlanIr, RoleContext, SchemaMeta, SchemaSnapshot, SequenceMeta, TableSnapshot,
  ViewMeta,
};
use anydb_spi_plugin::{PluginFuncDef, PluginOpDef, PluginTypeDef};
use anydb_spi_type::SqlType;

use crate::support::{ctx, func_call, out_type, role};

fn schema() -> Result<SchemaSnapshot, Error> {
  SchemaSnapshot::from_ddl("CREATE TABLE public.t (id int4, note text);")
}

fn bind(sql: &str) -> Result<PlanIr, Error> {
  let schema = schema()?;
  bind_sql(&schema, ctx(), role(), sql)
}

/// Catalog exposing polymorphic and invalid-metadata plugin functions.
struct PolyCatalog {
  base: SchemaSnapshot,
}

impl CatalogView for PolyCatalog {
  fn database_by_id(&self, db_id: DatabaseId) -> Option<&DatabaseMeta> {
    self.base.database_by_id(db_id)
  }

  fn database_by_name(&self, name: &str) -> Option<&DatabaseMeta> {
    self.base.database_by_name(name)
  }

  fn schema_by_name(&self, db_id: DatabaseId, name: &str) -> Option<&SchemaMeta> {
    self.base.schema_by_name(db_id, name)
  }

  fn schema_by_id(&self, schema_id: SchemaId) -> Option<&SchemaMeta> {
    self.base.schema_by_id(schema_id)
  }

  fn table_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&TableSnapshot> {
    self.base.table_by_name(schema_id, name)
  }

  fn table_by_id(&self, table_id: TableId) -> Option<&TableSnapshot> {
    self.base.table_by_id(table_id)
  }

  fn view_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&ViewMeta> {
    self.base.view_by_name(schema_id, name)
  }

  fn sequence_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&SequenceMeta> {
    self.base.sequence_by_name(schema_id, name)
  }

  fn enum_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&EnumTypeMeta> {
    self.base.enum_by_name(schema_id, name)
  }

  fn enum_by_oid(&self, oid: u32) -> Option<&EnumTypeMeta> {
    self.base.enum_by_oid(oid)
  }

  fn is_role_member(&self, user: &str, target_role: &str) -> bool {
    self.base.is_role_member(user, target_role)
  }

  fn func_arg_name_li(
    &self,
    _schema: Option<&str>,
    _name: &str,
    _arg_cnt: usize,
  ) -> Option<Vec<String>> {
    None
  }

  fn resolve_plugin_func(
    &self,
    _schema: Option<&str>,
    name: &str,
    arg_ty_li: &[SqlType],
  ) -> Option<PluginFuncDef> {
    match (name, arg_ty_li.len()) {
      ("bad_poly_no_args", 0) => Some(PluginFuncDef::static_scalar(
        "bad_poly_no_args",
        &[],
        SqlType::AnyElement,
      )),
      ("bad_poly_no_poly_param", 1) => Some(PluginFuncDef::static_scalar(
        "bad_poly_no_poly_param",
        &[SqlType::Int4],
        SqlType::AnyElement,
      )),
      ("poly_elem", 1) => Some(PluginFuncDef::static_scalar(
        "poly_elem",
        &[SqlType::AnyElement],
        SqlType::AnyElement,
      )),
      ("poly_pair", 2) => Some(PluginFuncDef::static_scalar(
        "poly_pair",
        &[SqlType::AnyElement, SqlType::AnyElement],
        SqlType::AnyElement,
      )),
      ("poly_nonarr_elem", 1) => Some(PluginFuncDef::static_scalar(
        "poly_nonarr_elem",
        &[SqlType::AnyNonArray],
        SqlType::AnyElement,
      )),
      ("poly_arr_elem_ret", 2) => Some(PluginFuncDef::static_scalar(
        "poly_arr_elem_ret",
        &[SqlType::AnyArray, SqlType::AnyElement],
        SqlType::AnyElement,
      )),
      ("poly_any_and_elem", 2) => Some(PluginFuncDef::static_scalar(
        "poly_any_and_elem",
        &[SqlType::Any, SqlType::AnyElement],
        SqlType::AnyElement,
      )),
      ("poly_raw_any", 1) => Some(PluginFuncDef::static_scalar(
        "poly_raw_any",
        &[SqlType::Any],
        SqlType::Any,
      )),
      ("poly_arr", 1) => Some(PluginFuncDef::static_scalar(
        "poly_arr",
        &[SqlType::AnyArray],
        SqlType::AnyArray,
      )),
      _ => None,
    }
  }

  fn plugin_op(
    &self,
    _symbol: &str,
    _left_ty: Option<SqlType>,
    _right_ty: SqlType,
  ) -> Option<PluginOpDef> {
    None
  }

  fn plugin_type(&self, _name: &str) -> Option<PluginTypeDef> {
    None
  }
}

#[test]
fn param_type_list_rejects_above_max_param() -> Result<(), Error> {
  let schema = schema()?;
  let over_limit = vec![SqlType::Int4; 65_536];
  assert!(matches!(
    Binder::bind_sql_typed(&schema, ctx(), role(), "SELECT 1", &over_limit),
    Err(Error::InvalidParameter(_))
  ));
  assert!(matches!(
    Binder::bind_sql_prepared(
      &schema,
      ctx(),
      role(),
      "SELECT 1",
      &over_limit,
      Some(over_limit.len()),
    ),
    Err(Error::InvalidParameter(_))
  ));

  let at_limit = vec![SqlType::Int4; 65_535];
  let ok = Binder::bind_sql_typed(&schema, ctx(), role(), "SELECT 1", &at_limit)?;
  assert_eq!(ok.param_li.len(), 65_535);
  assert!(matches!(
    Binder::bind_sql_typed(&schema, ctx(), role(), "SELECT $65536", &at_limit),
    Err(Error::InvalidParameter(_))
  ));
  assert!(matches!(
    Binder::bind_sql_typed(&schema, ctx(), role(), "SELECT :extra", &at_limit),
    Err(Error::InvalidParameter(_))
  ));
  Ok(())
}

#[test]
fn values_preserves_unknown_for_setops_and_defaults_to_text_for_select() -> Result<(), Error> {
  assert_eq!(
    out_type(&bind("SELECT * FROM (VALUES ('a'), ('b')) AS v")?, 0),
    Some(SqlType::Text)
  );
  assert_eq!(
    out_type(&bind("SELECT * FROM (VALUES (NULL)) AS v")?, 0),
    Some(SqlType::Text)
  );
  assert_eq!(
    out_type(&bind("VALUES (NULL) UNION SELECT 1")?, 0),
    Some(SqlType::Int4)
  );
  assert_eq!(
    out_type(&bind("SELECT * FROM (VALUES (1), (2.5)) AS v")?, 0),
    Some(SqlType::Numeric)
  );
  Ok(())
}

#[test]
fn scalar_unnest_rejects_unknown_and_keeps_array_element_type() -> Result<(), Error> {
  assert_eq!(
    out_type(&bind("SELECT unnest(ARRAY[1, 2])")?, 0),
    Some(SqlType::Int4)
  );
  assert_eq!(
    out_type(&bind("SELECT unnest(ARRAY['a', 'b'])")?, 0),
    Some(SqlType::Text)
  );
  for bad_sql in [
    "SELECT unnest(NULL)",
    "SELECT unnest('a')",
    "SELECT unnest('{1,2}')",
    "SELECT unnest(1)",
    "SELECT unnest($1)",
  ] {
    assert!(
      matches!(bind(bad_sql), Err(Error::TypeMismatch(_))),
      "expected TypeMismatch for {bad_sql}"
    );
  }
  let schema = schema()?;
  let typed = Binder::bind_sql_typed(
    &schema,
    ctx(),
    role(),
    "SELECT unnest($1)",
    &[SqlType::Int4Array],
  )?;
  assert_eq!(out_type(&typed, 0), Some(SqlType::Int4));
  Ok(())
}

#[test]
fn greatest_and_least_resolve_all_unknown_to_text_and_coerce_args() -> Result<(), Error> {
  let schema = schema()?;
  for sql in [
    "SELECT greatest('a', 'b')",
    "SELECT least(NULL, NULL)",
    "SELECT greatest('a', NULL)",
  ] {
    let plan = bind(sql)?;
    assert_eq!(out_type(&plan, 0), Some(SqlType::Text), "{sql}");
    let id = if sql.contains("greatest") {
      FuncId::Greatest
    } else {
      FuncId::Least
    };
    let (start, end) = func_call(&plan, id).ok_or_else(|| Error::Internal("missing extremum"))?;
    for arg in &plan.expr_arg_li[start as usize..end as usize] {
      let ty = plan.expr_ty_li.get(arg.index()).map(|item| item.sql_type);
      assert_eq!(ty, Some(SqlType::Text), "{sql}");
    }
  }
  let prepared =
    Binder::bind_sql_prepared(&schema, ctx(), role(), "SELECT greatest($1, $2)", &[], None)?;
  assert_eq!(out_type(&prepared, 0), Some(SqlType::Text));
  assert_eq!(
    prepared
      .param_li
      .iter()
      .map(|p| p.sql_type)
      .collect::<Vec<_>>(),
    vec![SqlType::Text, SqlType::Text]
  );
  Ok(())
}

#[test]
fn polymorphic_builtins_reject_undetermined_unknown_and_infer_concrete() -> Result<(), Error> {
  for bad_sql in [
    "SELECT array_append(NULL, NULL)",
    "SELECT array_append(NULL, 'a')",
    "SELECT array_append(NULL, ARRAY[1])",
    "SELECT array_append(ARRAY[1], 'a'::text)",
    "SELECT array_remove(NULL, NULL)",
    "SELECT array_remove(ARRAY[1], 'a'::text)",
    "SELECT array_cat(NULL, NULL)",
    "SELECT array_positions(NULL, NULL)",
    "SELECT array_positions(ARRAY[1], 'a'::text)",
    "SELECT array_cat(ARRAY[1], ARRAY['a'])",
  ] {
    assert!(
      matches!(bind(bad_sql), Err(Error::TypeMismatch(_))),
      "expected TypeMismatch for {bad_sql}"
    );
  }
  assert_eq!(
    out_type(&bind("SELECT array_append(NULL, 1)")?, 0),
    Some(SqlType::Int4Array)
  );
  assert_eq!(
    out_type(&bind("SELECT array_cat(NULL, ARRAY[1])")?, 0),
    Some(SqlType::Int4Array)
  );
  assert_eq!(
    out_type(&bind("SELECT oracle_nvl(NULL, 1)")?, 0),
    Some(SqlType::Int4)
  );
  assert_eq!(
    out_type(&bind("SELECT oracle_nvl(NULL, NULL)")?, 0),
    Some(SqlType::Text)
  );
  Ok(())
}

#[test]
fn polymorphic_plugin_metadata_and_unknown_inputs_fail_closed() -> Result<(), Error> {
  let catalog = PolyCatalog { base: schema()? };
  let role = RoleContext::role(RoleId::new(1));
  assert!(matches!(
    bind_sql(&catalog, ctx(), role, "SELECT bad_poly_no_args()"),
    Err(Error::Internal(_))
  ));
  assert!(matches!(
    bind_sql(&catalog, ctx(), role, "SELECT bad_poly_no_poly_param(1)"),
    Err(Error::Internal(_))
  ));
  assert!(matches!(
    bind_sql(&catalog, ctx(), role, "SELECT poly_elem(NULL)"),
    Err(Error::TypeMismatch(_))
  ));
  assert!(matches!(
    bind_sql(&catalog, ctx(), role, "SELECT poly_arr(1)"),
    Err(Error::TypeMismatch(_))
  ));
  assert_eq!(
    out_type(&bind_sql(&catalog, ctx(), role, "SELECT poly_elem(42)")?, 0),
    Some(SqlType::Int4)
  );
  assert_eq!(
    out_type(
      &bind_sql(&catalog, ctx(), role, "SELECT poly_arr(ARRAY[1])")?,
      0
    ),
    Some(SqlType::Int4Array)
  );
  // Multiple AnyElement arguments must agree in type.
  assert!(matches!(
    bind_sql(&catalog, ctx(), role, "SELECT poly_pair(1, 'a'::text)"),
    Err(Error::TypeMismatch(_))
  ));
  assert_eq!(
    out_type(
      &bind_sql(&catalog, ctx(), role, "SELECT poly_pair(NULL, 7)")?,
      0
    ),
    Some(SqlType::Int4)
  );
  // Raw `any` parameter does not constrain `anyelement`.
  assert_eq!(
    out_type(
      &bind_sql(
        &catalog,
        ctx(),
        role,
        "SELECT poly_any_and_elem(1, 'a'::text)"
      )?,
      0
    ),
    Some(SqlType::Text)
  );
  // Raw `any` alone cannot resolve a polymorphic return type.
  assert!(matches!(
    bind_sql(&catalog, ctx(), role, "SELECT poly_raw_any(1)"),
    Err(Error::Internal(_))
  ));
  // AnyNonArray on any parameter rejects array arguments even if ret is AnyElement.
  assert!(matches!(
    bind_sql(&catalog, ctx(), role, "SELECT poly_nonarr_elem(ARRAY[1])"),
    Err(Error::TypeMismatch(_))
  ));
  assert_eq!(
    out_type(
      &bind_sql(&catalog, ctx(), role, "SELECT poly_nonarr_elem(9)")?,
      0
    ),
    Some(SqlType::Int4)
  );
  // AnyArray + AnyElement must agree on the element type.
  assert!(matches!(
    bind_sql(
      &catalog,
      ctx(),
      role,
      "SELECT poly_arr_elem_ret(ARRAY[1], 'a'::text)"
    ),
    Err(Error::TypeMismatch(_))
  ));
  assert!(matches!(
    bind_sql(
      &catalog,
      ctx(),
      role,
      "SELECT poly_arr_elem_ret(NULL, ARRAY[1])"
    ),
    Err(Error::TypeMismatch(_))
  ));
  assert_eq!(
    out_type(
      &bind_sql(&catalog, ctx(), role, "SELECT poly_arr_elem_ret(NULL, 5)")?,
      0
    ),
    Some(SqlType::Int4)
  );
  Ok(())
}
