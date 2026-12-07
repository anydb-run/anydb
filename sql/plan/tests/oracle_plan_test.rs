//! Oracle multi-table insert arms bind through the generic planner.

use anydb_base::{ColId, RoleId, SchemaId, ScopeId, SqlType, TableId, TierPolicy};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_expr::ExprNode;
use anydb_plan::{
  BindContext, CatalogSnapshotView, IrBinder, MergeActionPlan, OFFLINE_DB_ID, OFFLINE_DB_NAME,
  OFFLINE_TENANT_ID, RoleContext, SchemaMeta, StmtKind, TableSnapshot,
};
use anydb_sql_dialect::OracleDialect;
use anydb_sql_ir::{
  Assignment, BinaryOp, FromItem, Ident, InsertSource, InsertStmt, IrExpr, IrStmt, MergeAction,
  MergeMatch, MergeSource, MergeStmt, MergeWhen, ObjectName, QueryStmt, SelectCore, SelectItem,
  SetExpr, TableRef, UnaryOp,
};
use hipstr::LocalHipStr;

const SCHEMA_ID: SchemaId = SchemaId::new(2);

fn table(name: &str, table_id: u64, col_li: &[(&str, SqlType)]) -> TableSnapshot {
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
    tenant_id: OFFLINE_TENANT_ID,
    db_id: OFFLINE_DB_ID,
    schema_id: SCHEMA_ID,
    table_id: TableId::new(table_id),
    name: LocalHipStr::from(String::from(name)),
    pg_oid: FIRST_USER_OID + u32::try_from(table_id).unwrap_or(1),
    phys_table_id: 1_024 + table_id as i64,
    scope_id: Some(ScopeId::new(7)),
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    relallfrozen: 0,
    table_version: 1,
    column_li,
    constraint_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  };
  TableSnapshot::from_meta(meta)
}

fn schema() -> SchemaMeta {
  SchemaMeta {
    schema_id: SCHEMA_ID,
    db_id: OFFLINE_DB_ID,
    name: LocalHipStr::from(String::from("ALICE")),
    owner_role_id: RoleId::new(1),
  }
}

fn col(name: &str) -> IrExpr {
  IrExpr::Column {
    qualifier_li: Vec::new(),
    name: Ident::new(name),
  }
}

fn qcol(qualifier: &str, name: &str) -> IrExpr {
  IrExpr::Column {
    qualifier_li: vec![Ident::new(qualifier)],
    name: Ident::new(name),
  }
}

fn int(value: i128) -> IrExpr {
  IrExpr::Int(value)
}

fn item(expr: IrExpr) -> SelectItem {
  SelectItem { expr, alias: None }
}

/// `SELECT X, Y FROM SRC` used as the multi-table insert source.
fn source_query() -> Box<QueryStmt> {
  Box::new(QueryStmt {
    with: None,
    body: SetExpr::Select(Box::new(SelectCore {
      distinct: false,
      item_li: vec![item(col("X")), item(col("Y"))],
      from_li: vec![FromItem::Table {
        name: ObjectName::simple("SRC"),
        alias: None,
      }],
      where_clause: None,
      group_by_li: Vec::new(),
      having: None,
    })),
    order_by_li: Vec::new(),
    limit: None,
    offset: None,
    locking_li: Vec::new(),
  })
}

/// One lowered `INSERT ALL` arm: pick one source column under a guard.
fn arm(table: &str, column: &str, picked: &str, guard: IrExpr) -> IrStmt {
  let outer = QueryStmt {
    with: None,
    body: SetExpr::Select(Box::new(SelectCore {
      distinct: false,
      item_li: vec![item(col(picked))],
      from_li: vec![FromItem::Subquery {
        query: source_query(),
        alias: Some(Ident::new("ORACLE$SRC")),
      }],
      where_clause: Some(Box::new(guard)),
      group_by_li: Vec::new(),
      having: None,
    })),
    order_by_li: Vec::new(),
    limit: None,
    offset: None,
    locking_li: Vec::new(),
  };
  IrStmt::Insert(Box::new(InsertStmt {
    with: None,
    table: ObjectName::simple(table),
    alias: None,
    column_li: vec![Ident::new(column)],
    source: InsertSource::Query(Box::new(outer)),
    on_conflict: None,
    returning_li: Vec::new(),
  }))
}

#[test]
fn lowered_insert_all_arms_bind_independently() {
  let table_li = [
    table("BIG", 1, &[("A", SqlType::Int8)]),
    table("SMALL", 2, &[("B", SqlType::Int8)]),
    table("SRC", 3, &[("X", SqlType::Int8), ("Y", SqlType::Int8)]),
  ];
  let schema_li = [schema()];
  let view = CatalogSnapshotView::new(&[], &schema_li, &table_li, &[], &[]);
  let positive = IrExpr::Binary {
    op: BinaryOp::Gt,
    left: Box::new(col("X")),
    right: Box::new(int(10)),
  };
  let negative = IrExpr::Unary {
    op: UnaryOp::Not,
    expr: Box::new(positive.clone()),
  };
  for stmt in [
    arm("BIG", "A", "X", positive),
    arm("SMALL", "B", "Y", negative),
  ] {
    let ctx =
      BindContext::<OracleDialect>::new(OFFLINE_TENANT_ID, OFFLINE_DB_ID, OFFLINE_DB_NAME, "ALICE");
    let plan = IrBinder::<_, OracleDialect>::new(&view, ctx, RoleContext::role(RoleId::new(1)))
      .bind(&stmt)
      .expect("bind insert arm");
    assert_eq!(plan.stmt_kind(), StmtKind::Insert);
    // The target relation and the shared source subquery are both pinned.
    assert_eq!(plan.source_li().len(), 2);
  }
}

#[test]
fn merge_insert_values_read_the_source_row_only() {
  let table_li = [
    table("TGT", 4, &[("ID", SqlType::Int8), ("VAL", SqlType::Int8)]),
    table("SRC_T", 5, &[("ID", SqlType::Int8), ("VAL", SqlType::Int8)]),
  ];
  let schema_li = [schema()];
  let view = CatalogSnapshotView::new(&[], &schema_li, &table_li, &[], &[]);
  let merge = MergeStmt {
    with: None,
    target: TableRef {
      name: ObjectName::simple("TGT"),
      alias: Some(Ident::new("T")),
    },
    source: MergeSource::Table(TableRef {
      name: ObjectName::simple("SRC_T"),
      alias: Some(Ident::new("S")),
    }),
    on: IrExpr::Binary {
      op: BinaryOp::Eq,
      left: Box::new(qcol("T", "ID")),
      right: Box::new(qcol("S", "ID")),
    },
    when_li: vec![
      MergeWhen {
        match_kind: MergeMatch::Matched,
        condition: None,
        action: MergeAction::Update {
          set_li: vec![Assignment {
            target: Ident::new("VAL"),
            value: qcol("S", "VAL"),
          }],
        },
      },
      MergeWhen {
        match_kind: MergeMatch::NotMatchedByTarget,
        condition: None,
        action: MergeAction::Insert {
          column_li: vec![Ident::new("ID"), Ident::new("VAL")],
          value_li: vec![qcol("S", "ID"), qcol("S", "VAL")],
        },
      },
    ],
    returning_li: Vec::new(),
  };
  let stmt = IrStmt::Merge(Box::new(merge));
  let ctx =
    BindContext::<OracleDialect>::new(OFFLINE_TENANT_ID, OFFLINE_DB_ID, OFFLINE_DB_NAME, "ALICE");
  let plan = IrBinder::<_, OracleDialect>::new(&view, ctx, RoleContext::role(RoleId::new(1)))
    .bind(&stmt)
    .expect("bind merge");
  assert_eq!(plan.stmt_kind(), StmtKind::Merge);
  let Some(MergeActionPlan::Insert { value_li, .. }) = plan
    .merge_when_li
    .iter()
    .find(|when| matches!(when.action, MergeActionPlan::Insert { .. }))
    .map(|when| &when.action)
  else {
    panic!("missing insert arm");
  };
  let mut slot_li = Vec::new();
  for expr in &plan.expr_ref_li[value_li.start as usize..value_li.end as usize] {
    match plan.expr_node_li.get(expr.index()) {
      Some(ExprNode::Column(slot)) => slot_li.push(*slot),
      other => panic!("unexpected insert value {other:?}"),
    }
  }
  assert_eq!(slot_li, vec![0, 1]);
}

#[test]
fn dual_select_uses_the_single_row_source() {
  let schema_li = [schema()];
  let view = CatalogSnapshotView::new(&[], &schema_li, &[], &[], &[]);
  let stmt = IrStmt::Select(Box::new(QueryStmt {
    with: None,
    body: SetExpr::Select(Box::new(SelectCore {
      distinct: false,
      item_li: vec![item(IrExpr::Int(1))],
      from_li: Vec::new(),
      where_clause: None,
      group_by_li: Vec::new(),
      having: None,
    })),
    order_by_li: Vec::new(),
    limit: None,
    offset: None,
    locking_li: Vec::new(),
  }));
  let ctx =
    BindContext::<OracleDialect>::new(OFFLINE_TENANT_ID, OFFLINE_DB_ID, OFFLINE_DB_NAME, "ALICE");
  let plan = IrBinder::<_, OracleDialect>::new(&view, ctx, RoleContext::role(RoleId::new(1)))
    .bind(&stmt)
    .expect("bind DUAL select");
  assert!(plan.output_li().len() == 1);
  assert_eq!(plan.param_li().len(), 0);
}
