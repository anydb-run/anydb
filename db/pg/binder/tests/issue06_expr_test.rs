//! Issue 06 binding: `AT TIME ZONE`, subscripting, JSONB and array built-ins.

use anydb_base::{DatabaseId, RoleId, SqlType, TenantId};
use anydb_expr::{ExprNode, FuncId};
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{AggFunc, BindContext, Error, PlanIr, RoleContext, SchemaSnapshot};

fn ctx() -> BindContext {
  BindContext::new(TenantId::new(1), DatabaseId::new(1), "anydb", "alice")
}

fn bind(sql: &str) -> Result<PlanIr, Error> {
  let schema = SchemaSnapshot::from_ddl(
    "CREATE TABLE jb (id int8, k text, doc jsonb);\
     CREATE TABLE nums (v int8);",
  )?;
  bind_sql(&schema, ctx(), RoleContext::role(RoleId::new(1)), sql)
}

fn func_call(plan: &PlanIr, id: FuncId) -> Option<(u32, u32)> {
  plan.expr_node_li.iter().find_map(|node| match node {
    ExprNode::FuncCall { id: found, arg_li } if found == &id => Some((arg_li.start, arg_li.end)),
    _ => None,
  })
}

#[test]
fn jsonb_build_object_keeps_every_argument() -> Result<(), Error> {
  let plan = bind("SELECT jsonb_build_object('a', 1, 'b', 2)")?;
  let (start, end) =
    func_call(&plan, FuncId::JsonbBuildObject).ok_or_else(|| Error::Internal("missing call"))?;
  assert_eq!(end - start, 4);
  Ok(())
}

#[test]
fn at_time_zone_selects_result_type() -> Result<(), Error> {
  let plan = bind("SELECT '2024-01-01 12:00:00+00'::timestamptz AT TIME ZONE 'UTC'")?;
  let (start, end) =
    func_call(&plan, FuncId::Timezone).ok_or_else(|| Error::Internal("missing call"))?;
  assert_eq!(end - start, 2);
  assert_eq!(plan.output_li()[0].sql_type, SqlType::Timestamp);
  Ok(())
}

#[test]
fn array_and_jsonb_subscripts_bind() -> Result<(), Error> {
  let array = bind("SELECT (ARRAY[10, 20, 30])[2]")?;
  assert!(func_call(&array, FuncId::ArrayGet).is_some());
  let slice = bind("SELECT (ARRAY[10, 20, 30])[2:3]")?;
  assert!(func_call(&slice, FuncId::ArraySlice).is_some());
  let jsonb = bind("SELECT (doc)['a']['b'] FROM jb")?;
  assert!(func_call(&jsonb, FuncId::JsonbGet).is_some());
  Ok(())
}

#[test]
fn jsonb_aggregates_bind() -> Result<(), Error> {
  let agg = bind("SELECT jsonb_agg(id) FROM jb")?;
  assert_eq!(
    agg.agg_item_li.first().map(|item| item.func),
    Some(AggFunc::JsonbAgg)
  );
  let object = bind("SELECT jsonb_object_agg(k, id) FROM jb")?;
  assert_eq!(
    object.agg_item_li.first().map(|item| item.func),
    Some(AggFunc::JsonbObjectAgg)
  );
  Ok(())
}
