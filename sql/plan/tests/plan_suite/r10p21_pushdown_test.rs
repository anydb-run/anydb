//! End-to-end SQL pushdown for parameter-slot literals and bpchar `rtrim`.

use anydb_base::{DatabaseId, OrgId, RoleId, SchemaId, SqlType, TableId};
use anydb_expr::{
  ColumnHint, EvalPolicy, ExprId, ExprIr, ExprNode, FuncId, SchemaHint, is_tikv_pushable,
};
use anydb_plan::{
  BindContext, CatalogSnapshotView, Error, IrBinder, OFFLINE_DB_NAME, PlanIr, RoleContext,
  SchemaMeta, TableSnapshot,
  opt::{LocalExec, PushdownSplitter, ScanPushdown, SplitterCtx, param_schema_hint},
};
use anydb_sql_dialect::PgDialect;
use anydb_sql_ir::{
  BinaryOp, FromItem, FuncCall, Ident, IrExpr, IrStmt, ObjectName, QueryStmt, SelectCore,
  SelectItem, SetExpr,
};

use crate::support::{col, fixture_table, item, schema_meta as schema};

struct Fixture {
  schema_li: Vec<SchemaMeta>,
  table_li: Vec<TableSnapshot>,
}

impl Fixture {
  fn new() -> Self {
    Self {
      schema_li: vec![schema(SchemaId::new(1), "public")],
      table_li: vec![
        fixture_table(
          SchemaId::new(1),
          TableId::new(1),
          "hits",
          &[("Referer", SqlType::Text)],
        ),
        fixture_table(
          SchemaId::new(1),
          TableId::new(2),
          "bp",
          &[("c", SqlType::Bpchar)],
        ),
      ],
    }
  }

  fn view(&self) -> CatalogSnapshotView<'_> {
    CatalogSnapshotView::new(&[], &self.schema_li, &self.table_li, &[], &[])
  }
}

fn bind(fixture: &Fixture, stmt: &IrStmt) -> Result<PlanIr, Error> {
  let ctx =
    BindContext::<PgDialect>::new(OrgId::new(1), DatabaseId::new(1), OFFLINE_DB_NAME, "alice");
  IrBinder::<_, PgDialect>::new(&fixture.view(), ctx, RoleContext::role(RoleId::new(1))).bind(stmt)
}

fn query(
  item_li: Vec<SelectItem>,
  from: &str,
  where_clause: Option<Box<IrExpr>>,
  group_by_li: Vec<IrExpr>,
) -> IrStmt {
  IrStmt::Select(Box::new(QueryStmt {
    body: SetExpr::Select(Box::new(SelectCore {
      item_li,
      from_li: vec![FromItem::Table {
        name: ObjectName::simple(from),
        alias: None,
      }],
      where_clause,
      group_by_li,
      ..SelectCore::default()
    })),
    ..QueryStmt::default()
  }))
}

fn call(name: &str, arg_li: Vec<IrExpr>) -> IrExpr {
  IrExpr::FuncCall(Box::new(FuncCall {
    name: ObjectName::simple(name),
    arg_li,
    distinct: false,
    filter: None,
    order_by_li: Vec::new(),
    over: None,
  }))
}

fn regexp_key() -> IrExpr {
  call(
    "regexp_replace",
    vec![
      col("referer"),
      IrExpr::Text(r"^https?://(?:www\.)?([^/]+)/.*$".into()),
      IrExpr::Text(r"\1".into()),
    ],
  )
}

fn contains_func(ir: &ExprIr<'_>, id: ExprId, target: FuncId) -> bool {
  let Some(node) = ir.node(id) else {
    return false;
  };
  match node {
    ExprNode::FuncCall { id, arg_li } => {
      *id == target
        || ir
          .arg_slice(arg_li.clone())
          .is_some_and(|args| args.iter().any(|&arg| contains_func(ir, arg, target)))
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. } => {
      contains_func(ir, *left, target) || contains_func(ir, *right, target)
    }
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } => contains_func(ir, *arg, target),
    _ => false,
  }
}

#[test]
fn q29_regexp_replace_param_literals_reach_partial_aggregate() -> Result<(), Error> {
  let fixture = Fixture::new();
  let group = regexp_key();
  let stmt = query(
    vec![
      SelectItem {
        expr: group.clone(),
        alias: Some(Ident::new("k")),
      },
      item(call("count", vec![col("referer")])),
    ],
    "hits",
    Some(Box::new(IrExpr::Binary {
      op: BinaryOp::NotEq,
      left: Box::new(col("referer")),
      right: Box::new(IrExpr::Text("".into())),
    })),
    vec![group],
  );
  let plan = bind(&fixture, &stmt)?;
  let split = PushdownSplitter::<PgDialect>::new(
    plan.as_ref(),
    SplitterCtx {
      col_hint_li: vec![ColumnHint::new(SqlType::Text)],
      ..SplitterCtx::default()
    },
  )
  .split(plan.root())?;

  let Some(ScanPushdown::PartialAgg { group_by_li, .. }) = split
    .exec_li
    .iter()
    .find(|exec| matches!(exec, ScanPushdown::PartialAgg { .. }))
  else {
    panic!(
      "Q29 grouping expression must enter a partial aggregate, got {:?}",
      split.exec_li
    );
  };
  assert!(
    !group_by_li.is_empty(),
    "partial aggregate must carry the group key"
  );

  let (param_hint_li, value_li) = param_schema_hint(&plan.slot_li, &plan.param_li);
  let col_hint_li = [ColumnHint::new(SqlType::Text)];
  let hint = SchemaHint::with_param_value(&col_hint_li, &param_hint_li, &value_li);
  let ir = plan.expr_ir();
  assert!(!is_tikv_pushable(&ir, group_by_li[0], &hint, EvalPolicy::PG).is_local());
  assert!(
    contains_func(&ir, group_by_li[0], FuncId::RegexpReplace),
    "group key must contain RegexpReplace"
  );
  Ok(())
}

#[test]
fn bpchar_equality_pushes_rtrim_selection() -> Result<(), Error> {
  let fixture = Fixture::new();
  let stmt = query(
    vec![item(col("c"))],
    "bp",
    Some(Box::new(IrExpr::Binary {
      op: BinaryOp::Eq,
      left: Box::new(col("c")),
      right: Box::new(IrExpr::Text("R".into())),
    })),
    Vec::new(),
  );
  let plan = bind(&fixture, &stmt)?;
  let split = PushdownSplitter::<PgDialect>::new(
    plan.as_ref(),
    SplitterCtx {
      col_hint_li: vec![ColumnHint::new(SqlType::Bpchar)],
      ..SplitterCtx::default()
    },
  )
  .split(plan.root())?;

  let Some(ScanPushdown::Selection { pred_li }) = split
    .exec_li
    .iter()
    .find(|exec| matches!(exec, ScanPushdown::Selection { .. }))
  else {
    panic!(
      "bpchar equality must reach Selection, got {:?}",
      split.exec_li
    );
  };
  assert!(!pred_li.is_empty());
  assert!(
    !split
      .local_li
      .iter()
      .any(|local| matches!(local, LocalExec::LocalFilter { .. })),
    "bpchar predicate must not remain in a local filter: {:?}",
    split.local_li
  );

  let (param_hint_li, value_li) = param_schema_hint(&plan.slot_li, &plan.param_li);
  let col_hint_li = [ColumnHint::new(SqlType::Bpchar)];
  let hint = SchemaHint::with_param_value(&col_hint_li, &param_hint_li, &value_li);
  let ir = plan.expr_ir();
  assert!(!is_tikv_pushable(&ir, pred_li[0], &hint, EvalPolicy::PG).is_local());
  Ok(())
}
