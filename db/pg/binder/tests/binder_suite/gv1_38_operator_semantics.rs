//! Regression tests for operator binding precision, cast strictness, and temporal arithmetic.

use anydb_base::{DatabaseId, SchemaId, TableId};
use anydb_catalog::{DatabaseMeta, EnumTypeMeta};
use anydb_expr::{BinaryOp, ExprNode, FuncId};
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{
  CatalogView, Error, PlanIr, SchemaMeta, SchemaSnapshot, SequenceMeta, TableSnapshot, ViewMeta,
  ir::{BoundValue, Slot},
};
use anydb_spi_plugin::{PluginFuncDef, PluginOpDef, PluginTypeDef};
use anydb_spi_type::SqlType;

use crate::support::{ctx, role};

fn schema() -> Result<SchemaSnapshot, Error> {
  SchemaSnapshot::from_ddl(
    "CREATE TABLE public.t (\
       id int8, \
       note text, \
       raw bytea, \
       num numeric, \
       emb vector, \
       d date, \
       tm time, \
       tmtz timetz, \
       b bit(3)\
     );",
  )
}

fn bind(sql: &str) -> Result<PlanIr, Error> {
  let snap = schema()?;
  bind_sql(&snap, ctx(), role(), sql)
}

fn has_binary(plan: &PlanIr, want: BinaryOp) -> bool {
  plan
    .expr_node_li
    .iter()
    .any(|node| matches!(node, ExprNode::Binary { op, .. } if *op == want))
}

fn has_func(plan: &PlanIr, want: FuncId) -> bool {
  plan
    .expr_node_li
    .iter()
    .any(|node| matches!(node, ExprNode::FuncCall { id, .. } if *id == want))
}

struct TextDistCatalog {
  inner: SchemaSnapshot,
}

impl CatalogView for TextDistCatalog {
  fn database_by_id(&self, db_id: DatabaseId) -> Option<&DatabaseMeta> {
    CatalogView::database_by_id(&self.inner, db_id)
  }

  fn database_by_name(&self, name: &str) -> Option<&DatabaseMeta> {
    CatalogView::database_by_name(&self.inner, name)
  }

  fn schema_by_name(&self, db_id: DatabaseId, name: &str) -> Option<&SchemaMeta> {
    CatalogView::schema_by_name(&self.inner, db_id, name)
  }

  fn schema_by_id(&self, schema_id: SchemaId) -> Option<&SchemaMeta> {
    CatalogView::schema_by_id(&self.inner, schema_id)
  }

  fn table_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&TableSnapshot> {
    CatalogView::table_by_name(&self.inner, schema_id, name)
  }

  fn table_by_id(&self, table_id: TableId) -> Option<&TableSnapshot> {
    CatalogView::table_by_id(&self.inner, table_id)
  }

  fn view_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&ViewMeta> {
    CatalogView::view_by_name(&self.inner, schema_id, name)
  }

  fn sequence_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&SequenceMeta> {
    CatalogView::sequence_by_name(&self.inner, schema_id, name)
  }

  fn enum_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&EnumTypeMeta> {
    CatalogView::enum_by_name(&self.inner, schema_id, name)
  }

  fn enum_by_oid(&self, oid: u32) -> Option<&EnumTypeMeta> {
    CatalogView::enum_by_oid(&self.inner, oid)
  }

  fn is_role_member(&self, user: &str, target_role: &str) -> bool {
    CatalogView::is_role_member(&self.inner, user, target_role)
  }

  fn resolve_plugin_func(
    &self,
    schema: Option<&str>,
    name: &str,
    arg_ty_li: &[SqlType],
  ) -> Option<PluginFuncDef> {
    CatalogView::resolve_plugin_func(&self.inner, schema, name, arg_ty_li)
  }

  fn func_arg_name_li(
    &self,
    schema: Option<&str>,
    name: &str,
    arg_cnt: usize,
  ) -> Option<Vec<String>> {
    CatalogView::func_arg_name_li(&self.inner, schema, name, arg_cnt)
  }

  fn plugin_op(
    &self,
    symbol: &str,
    left_ty: Option<SqlType>,
    right_ty: SqlType,
  ) -> Option<PluginOpDef> {
    if symbol == "<->" && left_ty == Some(SqlType::Text) && right_ty == SqlType::Text {
      return Some(PluginOpDef::static_binary(
        "<->",
        Some(SqlType::Text),
        SqlType::Text,
        SqlType::Float4,
        "similarity_dist",
      ));
    }
    CatalogView::plugin_op(&self.inner, symbol, left_ty, right_ty)
  }

  fn plugin_type(&self, name: &str) -> Option<PluginTypeDef> {
    CatalogView::plugin_type(&self.inner, name)
  }
}

#[test]
fn vector_operators_reject_non_vector_without_blind_cast() -> Result<(), Error> {
  let vec_plan = bind("SELECT emb <-> '[1,0,0]', emb <=> $1 FROM t")?;
  assert_eq!(vec_plan.output_li()[0].sql_type, SqlType::Float8);
  assert_eq!(vec_plan.output_li()[1].sql_type, SqlType::Float8);
  assert!(has_func(&vec_plan, FuncId::VecL2Distance));
  assert!(has_func(&vec_plan, FuncId::VecCosineDistance));

  for sql in [
    "SELECT 1 <-> 2",
    "SELECT 'a' <-> 'b'",
    "SELECT note <-> 'abc'::text FROM t",
    "SELECT d <=> d FROM t",
  ] {
    assert!(
      matches!(bind(sql), Err(Error::Unsupported(_))),
      "expected Unsupported for `{sql}`"
    );
  }
  assert!(matches!(
    bind("SELECT emb <-> 'bad'::text FROM t"),
    Err(Error::TypeMismatch(_))
  ));

  let catalog = TextDistCatalog { inner: schema()? };
  let plugin_plan = bind_sql(
    &catalog,
    ctx(),
    role(),
    "SELECT note <-> 'car'::text FROM t",
  )?;
  assert_eq!(plugin_plan.output_li()[0].sql_type, SqlType::Float4);
  assert!(has_func(&plugin_plan, FuncId::ExtFunc));
  Ok(())
}

#[test]
fn exponentiation_keeps_numeric_exact_and_avoids_float8_loss() -> Result<(), Error> {
  let int_pow = bind("SELECT 2 ^ 3")?;
  assert_eq!(int_pow.output_li()[0].sql_type, SqlType::Float8);
  assert!(has_func(&int_pow, FuncId::Power));

  let num_pow = bind("SELECT num ^ 2 FROM t")?;
  assert_eq!(num_pow.output_li()[0].sql_type, SqlType::Numeric);
  assert!(has_binary(&num_pow, BinaryOp::Mul));
  assert!(!has_func(&num_pow, FuncId::Power));

  let int_base = bind("SELECT id ^ 2::numeric FROM t")?;
  assert_eq!(int_base.output_li()[0].sql_type, SqlType::Numeric);
  assert!(
    int_base.expr_node_li.iter().any(|node| matches!(
      node,
      ExprNode::Cast {
        to: SqlType::Numeric,
        ..
      }
    )),
    "a non-numeric base must be cast to numeric before repeated multiplication"
  );

  let fractional_base = bind("SELECT 1.5 ^ 2")?;
  assert_eq!(fractional_base.output_li()[0].sql_type, SqlType::Numeric);
  assert!(!has_func(&fractional_base, FuncId::Power));

  let high_precision = bind("SELECT 2::numeric ^ 100::numeric")?;
  assert_eq!(high_precision.output_li()[0].sql_type, SqlType::Numeric);
  let literal = high_precision
    .expr_node_li
    .iter()
    .find_map(|node| match node {
      ExprNode::Param(slot) => match high_precision.slot_li.get(*slot as usize) {
        Some(Slot::Literal(BoundValue::Numeric(text))) => Some(text.as_str()),
        _ => None,
      },
      _ => None,
    });
  assert_eq!(
    literal,
    Some("1267650600228229401496703205376"),
    "2::numeric ^ 100::numeric must keep every decimal digit"
  );

  let power_func = bind("SELECT power(2::numeric, 100::numeric)")?;
  assert_eq!(power_func.output_li()[0].sql_type, SqlType::Numeric);
  assert!(!has_func(&power_func, FuncId::Power));

  for sql in ["SELECT 2 ^ num FROM t", "SELECT num ^ 1.5 FROM t"] {
    assert!(
      matches!(bind(sql), Err(Error::Unsupported(_))),
      "expected Unsupported for `{sql}`"
    );
  }
  Ok(())
}

#[test]
fn concat_handles_bit_and_rejects_bytea_or_non_text_blind_cast() -> Result<(), Error> {
  let text_num = bind("SELECT 'id=' || id FROM t")?;
  assert_eq!(text_num.output_li()[0].sql_type, SqlType::Text);
  assert!(has_binary(&text_num, BinaryOp::Concat));

  let bit_plan = bind("SELECT b || b FROM t")?;
  assert_eq!(bit_plan.output_li()[0].sql_type, SqlType::Bit);
  assert!(has_binary(&bit_plan, BinaryOp::Concat));

  let varbit_plan = bind("SELECT b::varbit || B'01' FROM t")?;
  assert_eq!(varbit_plan.output_li()[0].sql_type, SqlType::VarBit);
  assert!(has_binary(&varbit_plan, BinaryOp::Concat));

  for sql in [
    "SELECT raw || raw FROM t",
    "SELECT raw || '\\x01' FROM t",
    "SELECT '\\x01' || raw FROM t",
  ] {
    let plan = bind(sql)?;
    assert_eq!(plan.output_li()[0].sql_type, SqlType::Bytea);
    assert!(has_binary(&plan, BinaryOp::Concat));
  }

  for sql in [
    "SELECT 1 || 2",
    "SELECT true || false",
    "SELECT raw || id FROM t",
  ] {
    assert!(
      matches!(bind(sql), Err(Error::Unsupported(_))),
      "expected Unsupported for `{sql}`"
    );
  }
  Ok(())
}

#[test]
fn regex_preserves_modifiers_and_rejects_non_string_assignment_casts() -> Result<(), Error> {
  let cs = bind("SELECT note ~ '^a' FROM t")?;
  assert_eq!(cs.output_li()[0].sql_type, SqlType::Bool);
  assert!(has_binary(&cs, BinaryOp::RegexMatch));
  assert!(
    cs.func_name_li()
      .iter()
      .any(|name| name.as_str() == "pg_catalog.regex_match")
  );

  let ci = bind("SELECT note ~* '^a' FROM t")?;
  assert_eq!(ci.output_li()[0].sql_type, SqlType::Bool);
  assert!(has_binary(&ci, BinaryOp::RegexMatchInsensitive));
  assert!(
    ci.func_name_li()
      .iter()
      .any(|name| name.as_str() == "pg_catalog.regex_match_insensitive")
  );

  let not_ci = bind("SELECT note !~* '^a' FROM t")?;
  assert!(has_binary(&not_ci, BinaryOp::RegexMatchInsensitive));
  assert!(
    not_ci
      .expr_node_li
      .iter()
      .any(|node| matches!(node, ExprNode::Not(_)))
  );

  for sql in [
    "SELECT id ~ '^1' FROM t",
    "SELECT raw ~ 'a' FROM t",
    "SELECT true ~ 't'",
  ] {
    assert!(
      matches!(bind(sql), Err(Error::TypeMismatch(_))),
      "expected TypeMismatch for `{sql}`"
    );
  }
  Ok(())
}

#[test]
fn date_plus_time_and_timetz_bind_to_timestamp_types() -> Result<(), Error> {
  let dt_tm = bind("SELECT d + tm, tm + d FROM t")?;
  assert_eq!(dt_tm.output_li()[0].sql_type, SqlType::Timestamp);
  assert_eq!(dt_tm.output_li()[1].sql_type, SqlType::Timestamp);
  assert!(has_binary(&dt_tm, BinaryOp::Add));

  let dt_tmtz = bind("SELECT d + tmtz, tmtz + d FROM t")?;
  assert_eq!(dt_tmtz.output_li()[0].sql_type, SqlType::TimestampTz);
  assert_eq!(dt_tmtz.output_li()[1].sql_type, SqlType::TimestampTz);

  let tmtz_iv = bind("SELECT tmtz + interval '1 hour', interval '1 hour' + tmtz FROM t")?;
  assert_eq!(tmtz_iv.output_li()[0].sql_type, SqlType::TimeTz);
  assert_eq!(tmtz_iv.output_li()[1].sql_type, SqlType::TimeTz);

  let tmtz_diff = bind("SELECT tmtz - tmtz FROM t")?;
  assert_eq!(tmtz_diff.output_li()[0].sql_type, SqlType::Interval);

  // PostgreSQL rejects date minus time/timetz and timetz minus date.
  for sql in [
    "SELECT d - tm FROM t",
    "SELECT d - tmtz FROM t",
    "SELECT tmtz - d FROM t",
  ] {
    assert!(bind(sql).is_err(), "expected bind error for `{sql}`");
  }
  Ok(())
}
