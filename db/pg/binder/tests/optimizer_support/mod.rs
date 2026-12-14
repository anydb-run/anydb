//! Shared fixtures for the optimizer integration tests.

use anydb_base::{DatabaseId, RoleId, TenantId};
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{
  BindContext, Error, OFFLINE_DB_NAME, PlanId, PlanIr, PlanNode, RoleContext, SchemaSnapshot,
};
use anydb_sql_dialect::PgDialect;

pub fn ctx() -> BindContext<PgDialect> {
  BindContext::<PgDialect>::new(
    TenantId::new(1),
    DatabaseId::new(1),
    OFFLINE_DB_NAME,
    "alice",
  )
}

pub fn role() -> RoleContext {
  RoleContext::role(RoleId::new(1))
}

pub fn bind(schema: &SchemaSnapshot, sql: &str) -> Result<PlanIr, Error> {
  bind_sql(schema, ctx(), role(), sql)
}

pub fn plain_schema() -> Result<SchemaSnapshot, Error> {
  SchemaSnapshot::from_ddl(
    "CREATE TABLE plain (id int8 NOT NULL, name text, v int8, score float8, emb vector);",
  )
}

pub fn first_node(plan: &PlanIr, pred: impl Fn(&PlanNode) -> bool) -> Option<&PlanNode> {
  (0..64)
    .filter_map(|index| plan.node(PlanId(index)))
    .find(|node| pred(node))
}

pub fn filter_pred(plan: &PlanIr, id: PlanId) -> Option<anydb_expr::ExprId> {
  match plan.node(id)? {
    PlanNode::Filter { pred, .. } => Some(*pred),
    PlanNode::Project { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::Lateral { input, .. }
    | PlanNode::CteRef(input) => filter_pred(plan, *input),
    PlanNode::Aggregate(agg) => filter_pred(plan, agg.input),
    PlanNode::Window(window) => filter_pred(plan, window.input),
    _ => None,
  }
}
