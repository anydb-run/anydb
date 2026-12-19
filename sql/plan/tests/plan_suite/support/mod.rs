//! Test-only helpers shared by the plan integration tests.

use anydb_base::{
  ColId, DatabaseId, EngineKind, IndexId, OrgId, RoleId, SchemaId, ScopeId, SqlType, TableId,
  TierPolicy,
};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, IndexMeta, ReplicaIdentity, TableMeta};
use anydb_expr::{ExprId, ExprNode};
use anydb_plan::{
  Error, ExprTy, OFFLINE_DB_ID, OFFLINE_ORG_ID, PlanId, PlanIr, PlanKey, PlanNode, PlanScope,
  ScanNode, SchemaMeta, TableSnapshot,
  opt::{PushdownPlan, SplitterCtx, TiKvPushdownSplitter},
};
use anydb_sql_dialect::PgDialect;
use anydb_sql_ir::{Ident, IrExpr, SelectItem};
use hipstr::LocalHipStr;

/// Builds a static hip string from a test literal.
pub fn hip(text: &str) -> LocalHipStr<'static> {
  LocalHipStr::from(String::from(text))
}

/// Builds a schema meta owned by the fixture role.
pub fn schema_meta(schema_id: SchemaId, name: &str) -> SchemaMeta {
  SchemaMeta {
    schema_id,
    db_id: OFFLINE_DB_ID,
    name: hip(name),
    owner_role_id: RoleId::new(1),
  }
}

/// Builds a bare column reference in the shared IR.
pub fn col(name: &str) -> IrExpr {
  IrExpr::Column {
    qualifier_li: Vec::new(),
    name: Ident::new(name),
  }
}

/// Builds a qualified column reference in the shared IR.
pub fn qcol(qualifier: &str, name: &str) -> IrExpr {
  IrExpr::Column {
    qualifier_li: vec![Ident::new(qualifier)],
    name: Ident::new(name),
  }
}

/// Builds an integer literal in the shared IR.
pub fn int(value: i128) -> IrExpr {
  IrExpr::Int(value)
}

/// Wraps an expression as an unaliased select item.
pub fn item(expr: IrExpr) -> SelectItem {
  SelectItem { expr, alias: None }
}

/// Pushes a nullable expression onto a plan.
pub fn expr(plan: &mut PlanIr, node: ExprNode, sql_type: SqlType) -> Result<ExprId, Error> {
  plan.push_expr(
    node,
    ExprTy {
      sql_type,
      nullable: true,
    },
  )
}

/// Builds a plain index meta for access-path tests.
pub fn index(index_id: u64, key_col_li: Vec<ColId>) -> IndexMeta {
  IndexMeta::new(IndexId::new(index_id), "event_idx", 0, key_col_li)
}

/// Builds a single hot-tier scan node.
pub fn build_scan(
  plan: &mut PlanIr,
  col_cnt: u32,
  filter: Option<ExprId>,
) -> Result<PlanId, Error> {
  plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 1,
    scope_id: None,
    col_li: 0..col_cnt,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))
}

/// Splits a plan with the pushdown splitter.
pub fn split_plan(plan: &PlanIr, ctx: SplitterCtx) -> Result<PushdownPlan, Error> {
  TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), ctx).split(plan.root())
}

/// Oracle schema fixture used by the Oracle lowering tests.
pub fn oracle_schema() -> SchemaMeta {
  SchemaMeta {
    schema_id: SchemaId::new(2),
    db_id: OFFLINE_DB_ID,
    name: LocalHipStr::from(String::from("ALICE")),
    owner_role_id: RoleId::new(1),
  }
}

/// Oracle table fixture used by the Oracle lowering tests.
pub fn oracle_table(name: &str, table_id: u64, col_li: &[(&str, SqlType)]) -> TableSnapshot {
  let column_li = col_li
    .iter()
    .enumerate()
    .map(|(index, (col_name, ty))| {
      ColumnMeta::new(
        ColId::new(u32::try_from(index + 1).unwrap_or(1)),
        col_name,
        *ty,
      )
    })
    .collect();
  let meta = TableMeta {
    org_id: OFFLINE_ORG_ID,
    db_id: OFFLINE_DB_ID,
    schema_id: SchemaId::new(2),
    table_id: TableId::new(table_id),
    name: LocalHipStr::from(String::from(name)),
    pg_oid: FIRST_USER_OID + u32::try_from(table_id).unwrap_or(1),
    phys_table_id: 1_024 + table_id as i64,
    scope_id: Some(ScopeId::new(7)),
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li,
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  };
  TableSnapshot::from_meta(meta)
}

/// Builds the Mode A table fixture shared by the binder dialect tests.
pub fn fixture_table(
  schema_id: SchemaId,
  table_id: TableId,
  name: &str,
  col_li: &[(&str, SqlType)],
) -> TableSnapshot {
  shared_table(SharedTableSpec {
    org_id: OFFLINE_ORG_ID,
    db_id: OFFLINE_DB_ID,
    schema_id,
    table_id,
    name,
    scope_id: ScopeId::new(7),
    phys_table_id: 1_024 + table_id.get() as i64,
    col_li,
  })
}

/// Builds the canonical plan-cache key shared by the cache tests.
pub fn cache_key(text: &str) -> PlanKey {
  PlanKey::new(
    PlanScope::new(
      EngineKind::Pg,
      1,
      OrgId::new(1),
      DatabaseId::new(2),
      RoleId::new(3),
      false,
    )
    .with_path("public"),
    Vec::new(),
    text,
  )
}

/// Description of a Mode A table built by [`shared_table`].
#[derive(Debug, Clone, Copy)]
pub struct SharedTableSpec<'a> {
  /// Owning org.
  pub org_id: OrgId,
  /// Owning database.
  pub db_id: DatabaseId,
  /// Owning schema.
  pub schema_id: SchemaId,
  /// Logical table identifier.
  pub table_id: TableId,
  /// Table name.
  pub name: &'a str,
  /// Mode A isolation scope.
  pub scope_id: ScopeId,
  /// Shared physical template id.
  pub phys_table_id: i64,
  /// Columns in declaration order.
  pub col_li: &'a [(&'a str, SqlType)],
}

/// Convenience constructor for a Mode A table in tests.
pub fn shared_table(spec: SharedTableSpec<'_>) -> TableSnapshot {
  let SharedTableSpec {
    org_id,
    db_id,
    schema_id,
    table_id,
    name,
    scope_id,
    phys_table_id,
    col_li,
  } = spec;
  let mut column_li = Vec::with_capacity(col_li.len());
  for (index, (col_name, ty)) in col_li.iter().enumerate() {
    let Ok(col_id) = u32::try_from(index + 1) else {
      break;
    };
    column_li.push(ColumnMeta::new(ColId::new(col_id), col_name, *ty));
  }
  let meta = TableMeta {
    org_id,
    db_id,
    schema_id,
    table_id,
    name: LocalHipStr::from(name),
    pg_oid: FIRST_USER_OID + table_id.get() as u32,
    phys_table_id,
    scope_id: Some(scope_id),
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li,
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  };
  TableSnapshot::from_meta(meta)
}
