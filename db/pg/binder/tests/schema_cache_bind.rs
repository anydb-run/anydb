//! Binder coverage for `SchemaCache` alias columns and JSON table functions.

use anydb_base::{DatabaseId, RoleId, SqlType, TenantId};
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{
  BindContext, Error, OFFLINE_DB_NAME, PlanIr, PlanNode, RoleContext, SchemaSnapshot,
};
use anydb_sql_dialect::PgDialect;

fn bind(schema: &SchemaSnapshot, sql: &str) -> Result<PlanIr, Error> {
  let ctx = BindContext::<PgDialect>::new(
    TenantId::new(1),
    DatabaseId::new(1),
    OFFLINE_DB_NAME,
    "alice",
  );
  bind_sql(schema, ctx, RoleContext::role(RoleId::new(1)), sql)
}

fn schema() -> SchemaSnapshot {
  SchemaSnapshot::from_ddl("CREATE TABLE public.t (id int8, note text);").expect("schema")
}

fn first_output_type(plan: &PlanIr) -> Option<SqlType> {
  let mut id = plan.root();
  loop {
    match plan.node(id)? {
      PlanNode::Project { item_li, .. } => {
        let item = plan.project_item_li.get(item_li.start as usize)?;
        return Some(plan.expr_ty(item.expr).sql_type);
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
fn alias_column_definitions_override_table_function_types() {
  let plan = bind(
    &schema(),
    "SELECT x FROM generate_series(1, 3) AS g(x smallint)",
  )
  .expect("bind");
  assert_eq!(first_output_type(&plan), Some(SqlType::Int2));
}

#[test]
fn json_table_functions_share_the_jsonb_evaluator() {
  for sql in [
    "SELECT * FROM json_object_keys('{\"a\":1}'::json)",
    "SELECT * FROM json_each_text('{\"a\":1}'::json)",
    "SELECT * FROM jsonb_object_keys('{\"a\":1}'::jsonb)",
  ] {
    let plan = bind(&schema(), sql).expect(sql);
    assert_eq!(first_output_type(&plan), Some(SqlType::Text), "{sql}");
  }
}

#[test]
fn json_table_function_alias_keeps_record_column_names() {
  let plan = bind(
    &schema(),
    "SELECT k FROM json_object_keys('{\"a\":1}'::json) AS k",
  )
  .expect("bind");
  assert_eq!(first_output_type(&plan), Some(SqlType::Text));
}

#[test]
fn schema_cache_functions_and_casts_bind() {
  let schema = schema();
  for sql in [
    "SELECT 'json'::regtype::oid",
    "SELECT 'current_setting'::regproc::oid",
    "SELECT 'public.order_names'::regclass::oid",
    "SELECT pg_relation_is_updatable('public.t'::regclass, true)",
    "SELECT has_parameter_privilege('search_path', 'set')",
    "SELECT has_parameter_privilege(current_user::regrole::oid, 'search_path', 'set')",
    "SELECT parse_ident('public.t')",
    "SELECT proargtypes[0] FROM pg_proc",
    "SELECT * FROM unnest((SELECT proargtypes FROM pg_proc LIMIT 1))",
  ] {
    bind(&schema, sql).expect(sql);
  }
}
