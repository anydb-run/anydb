//! Oracle `RETURNING ... INTO` lowers to an explicit plan bind list.

use core::num::NonZeroU32;

use anydb_base::RoleId;
use anydb_plan::{
  BindContext, CatalogSnapshotView, Error as PlanError, IrBinder, MergeActionPlan, OFFLINE_DB_ID,
  OFFLINE_DB_NAME, OFFLINE_ORG_ID, PlanIr, PlanNode, RoleContext, TableSnapshot,
};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::OracleDialect;
use anydb_sql_ir::{
  Assignment, BinaryOp, DeleteStmt, Ident, InsertSource, InsertStmt, IrExpr, IrStmt, MergeAction,
  MergeMatch, MergeSource, MergeStmt, MergeWhen, ObjectName, ParamRef, SelectItem, TableRef,
  UpdateStmt,
};
use hipstr::LocalHipStr;

use crate::support::{col, int, item, oracle_schema as schema, oracle_table as table, qcol};

fn bind(table_li: &[TableSnapshot], stmt: &IrStmt) -> PlanIr {
  let schema_li = [schema()];
  let view = CatalogSnapshotView::new(&[], &schema_li, table_li, &[], &[]);
  let ctx =
    BindContext::<OracleDialect>::new(OFFLINE_ORG_ID, OFFLINE_DB_ID, OFFLINE_DB_NAME, "ALICE");
  IrBinder::<_, OracleDialect>::new(&view, ctx, RoleContext::role(RoleId::new(1)))
    .bind(stmt)
    .expect("bind statement")
}

fn try_bind(table_li: &[TableSnapshot], stmt: &IrStmt) -> Result<PlanIr, PlanError> {
  let schema_li = [schema()];
  let view = CatalogSnapshotView::new(&[], &schema_li, table_li, &[], &[]);
  let ctx =
    BindContext::<OracleDialect>::new(OFFLINE_ORG_ID, OFFLINE_DB_ID, OFFLINE_DB_NAME, "ALICE");
  IrBinder::<_, OracleDialect>::new(&view, ctx, RoleContext::role(RoleId::new(1))).bind(stmt)
}

fn named(name: &str) -> ParamRef {
  ParamRef::Named(LocalHipStr::from(String::from(name)))
}

fn insert_stmt(returning_li: Vec<SelectItem>, returning_into_li: Vec<ParamRef>) -> InsertStmt {
  InsertStmt {
    with: None,
    table: ObjectName::simple("T"),
    alias: None,
    column_li: vec![Ident::new("ID"), Ident::new("V")],
    source: InsertSource::RowList(vec![vec![int(1), int(2)]]),
    on_conflict: None,
    returning_li,
    returning_into_li,
  }
}

#[test]
fn insert_returning_into_binds_expressions_and_targets() {
  let table_li = [table(
    "T",
    30,
    &[("ID", SqlType::Int8), ("V", SqlType::Int8)],
  )];
  let stmt = insert_stmt(
    vec![
      item(col("ID")),
      item(IrExpr::Binary {
        op: BinaryOp::Add,
        left: Box::new(col("V")),
        right: Box::new(int(1)),
      }),
    ],
    vec![
      named("id"),
      ParamRef::Positional(NonZeroU32::new(2).expect("non-zero")),
    ],
  );
  let plan = bind(&table_li, &IrStmt::Insert(Box::new(stmt)));
  let Some(PlanNode::Insert(insert)) = plan.node(plan.root()) else {
    panic!("expected an insert root");
  };
  assert_eq!(insert.returning_li.end - insert.returning_li.start, 2);
  assert_eq!(insert.returning_into_li.len(), 2);
  assert!(matches!(
    &insert.returning_into_li[0],
    ParamRef::Named(name) if name.as_str() == "id"
  ));
}

#[test]
fn update_delete_and_merge_returning_into_reach_the_plan() {
  let table_li = [table(
    "T",
    31,
    &[
      ("ID", SqlType::Int8),
      ("V", SqlType::Int8),
      ("ROWID", SqlType::Text),
    ],
  )];
  let update = UpdateStmt {
    with: None,
    table: ObjectName::simple("T"),
    alias: None,
    set_li: vec![Assignment {
      target: Ident::new("V"),
      value: int(3),
    }],
    from_li: Vec::new(),
    where_clause: None,
    returning_li: vec![item(col("V"))],
    returning_into_li: vec![named("v")],
  };
  let plan = bind(&table_li, &IrStmt::Update(Box::new(update)));
  let Some(PlanNode::Update(update)) = plan.node(plan.root()) else {
    panic!("expected an update root");
  };
  assert_eq!(update.returning_into_li.len(), 1);

  let delete = DeleteStmt {
    with: None,
    table: ObjectName::simple("T"),
    alias: None,
    using_li: Vec::new(),
    where_clause: None,
    returning_li: vec![item(col("ROWID"))],
    returning_into_li: vec![named("r")],
  };
  let plan = bind(&table_li, &IrStmt::Delete(Box::new(delete)));
  let Some(PlanNode::Delete(delete)) = plan.node(plan.root()) else {
    panic!("expected a delete root");
  };
  assert_eq!(delete.returning_into_li.len(), 1);

  let merge = MergeStmt {
    with: None,
    target: TableRef {
      name: ObjectName::simple("T"),
      alias: Some(Ident::new("t")),
    },
    source: MergeSource::Table(TableRef {
      name: ObjectName::simple("T"),
      alias: Some(Ident::new("s")),
    }),
    on: IrExpr::Binary {
      op: BinaryOp::Eq,
      left: Box::new(qcol("t", "ID")),
      right: Box::new(qcol("s", "ID")),
    },
    when_li: vec![MergeWhen {
      match_kind: MergeMatch::Matched,
      condition: None,
      action: MergeAction::Delete,
    }],
    returning_li: vec![item(qcol("t", "ID"))],
    returning_into_li: vec![named("id")],
  };
  let plan = bind(&table_li, &IrStmt::Merge(Box::new(merge)));
  let Some(PlanNode::Merge(merge)) = plan.node(plan.root()) else {
    panic!("expected a merge root");
  };
  assert_eq!(merge.returning_into_li.len(), 1);
  assert!(matches!(
    plan.merge_when_li[0].action,
    MergeActionPlan::Delete
  ));
}

#[test]
fn returning_into_count_mismatch_fails_binding() {
  let table_li = [table("T", 32, &[("ID", SqlType::Int8)])];
  let stmt = InsertStmt {
    with: None,
    table: ObjectName::simple("T"),
    alias: None,
    column_li: vec![Ident::new("ID")],
    source: InsertSource::RowList(vec![vec![int(1)]]),
    on_conflict: None,
    returning_li: vec![item(col("ID"))],
    returning_into_li: vec![named("a"), named("b")],
  };
  let error = try_bind(&table_li, &IrStmt::Insert(Box::new(stmt))).expect_err("mismatch");
  assert!(matches!(
    error,
    PlanError::ReturningIntoCount { items: 1, binds: 2 }
  ));
  assert_eq!(error.sqlstate(), "21000");
}
