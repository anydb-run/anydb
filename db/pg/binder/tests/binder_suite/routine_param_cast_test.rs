//! Bare extended-protocol parameters keep their client-declared type when a
//! routine parameter only accepts them through an assignment cast.

use anydb_base::{DatabaseId, RoleId, SchemaId, TableId};
use anydb_catalog::{DatabaseMeta, EnumTypeMeta};
use anydb_expr::{CastContext, ExprId, ExprNode, can_cast};
use anydb_pg_binder::{Binder, SchemaSnapshotExt};
use anydb_plan::{
  CatalogView, Error, PlanIr, PlanNode, RoleContext, SchemaMeta, SchemaSnapshot, SequenceMeta,
  TableSnapshot, ViewMeta,
};
use anydb_spi_plugin::{PluginFuncDef, PluginOpDef, PluginTypeDef};
use anydb_spi_type::SqlType;

use crate::support::ctx;

/// Declared parameters of the fixture routine, mirroring
/// `mixed_log(p_id u64, p_zero u64, p_tag text, p_ip inet, p_val bytea)`.
const MIXED_LOG_ARG_LI: &[SqlType] = &[
  SqlType::Uint8,
  SqlType::Uint8,
  SqlType::Text,
  SqlType::Inet,
  SqlType::Bytea,
];

/// Declared parameters of `ov_text(text)`, a non-integer routine parameter.
const OV_TEXT_ARG_LI: &[SqlType] = &[SqlType::Text];

/// Catalog exposing one routine whose first parameter is unsigned.
struct MixedLogCatalog {
  base: SchemaSnapshot,
}

impl MixedLogCatalog {
  /// Routine parameter types of one fixture name.
  fn arg_ty_of(name: &str) -> Option<&'static [SqlType]> {
    match name {
      "mixed_log" => Some(MIXED_LOG_ARG_LI),
      "ov_text" => Some(OV_TEXT_ARG_LI),
      _ => None,
    }
  }
}

impl CatalogView for MixedLogCatalog {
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
    schema: Option<&str>,
    name: &str,
    arg_ty_li: &[SqlType],
  ) -> Option<PluginFuncDef> {
    if schema.is_some_and(|schema| !schema.eq_ignore_ascii_case("public")) {
      return None;
    }
    let declared = Self::arg_ty_of(name)?;
    if arg_ty_li.len() != declared.len() {
      return None;
    }
    // Mirror the catalog implicit-coercion rule so a strict lookup rejects
    // arguments only an assignment cast can adapt.
    let compatible = arg_ty_li.iter().zip(declared).all(|(&actual, &target)| {
      actual == target
        || actual == SqlType::Unknown
        || can_cast(actual, target, CastContext::Implicit)
    });
    if !compatible {
      return None;
    }
    Some(PluginFuncDef::static_scalar(
      match name {
        "ov_text" => "ov_text",
        _ => "mixed_log",
      },
      declared,
      SqlType::Int8,
    ))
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

fn catalog() -> Result<MixedLogCatalog, Error> {
  Ok(MixedLogCatalog {
    base: SchemaSnapshot::from_ddl("CREATE TABLE public.t (id int4);")?,
  })
}

fn bind_typed(
  catalog: &MixedLogCatalog,
  sql: &str,
  param_type_li: &[SqlType],
) -> Result<PlanIr, Error> {
  Binder::<'_, MixedLogCatalog>::bind_sql_typed(
    catalog,
    ctx(),
    RoleContext::role(RoleId::new(1)),
    sql,
    param_type_li,
  )
}

/// First argument expression of the `mixed_log` call in one projected plan.
fn call_arg_li(plan: &PlanIr) -> Option<Vec<ExprId>> {
  let mut id = plan.root();
  loop {
    match plan.node(id)? {
      PlanNode::Project { item_li, .. } => {
        let item = plan.project_item_li.get(item_li.start as usize)?;
        let node = plan.expr_node_li.get(item.expr.index())?;
        if let ExprNode::FuncCall { arg_li, .. } = node
          && plan.func_name(item.expr) == Some("mixed_log")
        {
          return plan
            .expr_arg_li
            .get(arg_li.start as usize..arg_li.end as usize)
            .map(<[ExprId]>::to_vec);
        }
        return None;
      }
      PlanNode::Filter { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Lateral { input, .. }
      | PlanNode::CteRef(input) => id = *input,
      _ => return None,
    }
  }
}

#[test]
fn bare_param_adapts_to_unsigned_routine_parameter() -> Result<(), Error> {
  let catalog = catalog()?;
  let plan = bind_typed(
    &catalog,
    "SELECT public.mixed_log($1, 0::u64, 'smoke', '203.0.113.1'::inet, 'ok'::bytea)",
    &[SqlType::Int8],
  )?;
  // The declaration keeps the parameter's wire type.
  assert_eq!(
    plan.param_li().first().map(|info| info.sql_type),
    Some(SqlType::Int8)
  );
  let arg_li = call_arg_li(&plan).ok_or(Error::Internal("mixed_log call"))?;
  assert_eq!(arg_li.len(), MIXED_LOG_ARG_LI.len());
  // The argument reaches the routine through an assignment cast of the
  // declared parameter instead of failing overload resolution.
  assert_eq!(plan.expr_ty(arg_li[0]).sql_type, SqlType::Uint8);
  assert!(matches!(
    plan.expr_node_li.get(arg_li[0].index()),
    Some(ExprNode::Cast {
      arg,
      to: SqlType::Uint8,
      ..
    }) if matches!(plan.expr_node_li.get(arg.index()), Some(ExprNode::Param(_)))
  ));
  assert_eq!(
    plan.output_li().first().map(|col| col.sql_type),
    Some(SqlType::Int8)
  );
  Ok(())
}

#[test]
fn untyped_text_argument_matches_explicit_text_cast() -> Result<(), Error> {
  let catalog = catalog()?;
  let bind = |tag: &str| {
    let sql =
      format!("SELECT public.mixed_log($1, 0::u64, {tag}, '203.0.113.1'::inet, 'ok'::bytea)");
    bind_typed(&catalog, &sql, &[SqlType::Int8])
  };
  let arg_ty_li = |plan: &PlanIr| -> Result<Vec<SqlType>, Error> {
    Ok(
      call_arg_li(plan)
        .ok_or(Error::Internal("mixed_log call"))?
        .into_iter()
        .map(|arg| plan.expr_ty(arg).sql_type)
        .collect(),
    )
  };
  // The untyped literal and its explicit text form resolve to the same
  // routine argument types, and the declared parameter keeps its wire type.
  let literal = bind("'smoke'")?;
  let explicit = bind("'smoke'::text")?;
  for plan in [&literal, &explicit] {
    assert_eq!(
      plan.param_li().first().map(|info| info.sql_type),
      Some(SqlType::Int8)
    );
    assert_eq!(arg_ty_li(plan)?, MIXED_LOG_ARG_LI);
  }
  Ok(())
}

#[test]
fn non_parameter_argument_keeps_reporting_missing_routine() -> Result<(), Error> {
  let catalog = catalog()?;
  // A concrete signed expression is not a bare parameter, so the unsigned
  // routine parameter still rejects it.
  let Err(err) = bind_typed(
    &catalog,
    "SELECT public.mixed_log(77::int8, 0::u64, 'smoke', '203.0.113.1'::inet, 'ok'::bytea)",
    &[],
  ) else {
    return Err(Error::Internal("expected missing routine diagnostic"));
  };
  assert!(matches!(err, Error::UndefinedFunction(_)), "{err:?}");
  Ok(())
}

#[test]
fn non_integer_param_target_keeps_reporting_missing_routine() -> Result<(), Error> {
  let catalog = catalog()?;
  // `text` accepts `int8` only in assignment context, but a text routine
  // parameter is not an integer adaptation and stays unresolved. The unsigned
  // `mixed_log` overload proves the parameter itself is resolvable.
  let Err(err) = bind_typed(&catalog, "SELECT ov_text($1)", &[SqlType::Int8]) else {
    return Err(Error::Internal("expected missing routine diagnostic"));
  };
  assert!(matches!(err, Error::UndefinedFunction(_)), "{err:?}");
  let plan = bind_typed(
    &catalog,
    "SELECT public.mixed_log($1, 0::u64, 'smoke', '203.0.113.1'::inet, 'ok'::bytea)",
    &[SqlType::Int8],
  )?;
  assert_eq!(plan.output_li().len(), 1);
  Ok(())
}
