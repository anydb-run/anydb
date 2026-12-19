//! End-to-end SQL pushdown for parameter-slot literals and bpchar `rtrim`.

use anydb_base::{DatabaseId, OrgId, RoleId, SchemaId, SqlType, TableId};
use anydb_copr::compile_expr_ir;
use anydb_expr::{ColumnHint, EvalPolicy, SchemaHint};
use anydb_kv_proto::tipb::{Expr, ScalarFuncSig};
use anydb_plan::{
  BindContext, CatalogSnapshotView, Error, IrBinder, OFFLINE_DB_NAME, PlanIr, RoleContext,
  SchemaMeta, TableSnapshot,
  opt::{LocalExec, SplitterCtx, TiKvExec, TiKvPushdownSplitter, param_schema_hint},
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
  let ctx = BindContext::<PgDialect>::new(OrgId::new(1), DatabaseId::new(1), OFFLINE_DB_NAME, "alice");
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

fn contains_sig(expr: &Expr, sig: ScalarFuncSig) -> bool {
  expr.sig == sig as i32 || expr.child_li.iter().any(|child| contains_sig(child, sig))
}

#[test]
fn q29_regexp_replace_param_literals_reach_tikv_partial_aggregate() -> Result<(), Error> {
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
  let split = TiKvPushdownSplitter::<PgDialect>::new(
    plan.as_ref(),
    SplitterCtx {
      col_hint_li: vec![ColumnHint::new(SqlType::Text)],
      ..SplitterCtx::default()
    },
  )
  .split(plan.root())?;

  let Some(TiKvExec::PartialAgg { group_by_li, .. }) = split
    .exec_li
    .iter()
    .find(|exec| matches!(exec, TiKvExec::PartialAgg { .. }))
  else {
    panic!("Q29 grouping expression must enter a TiKV partial aggregate, got {:?}", split.exec_li);
  };
  assert!(!group_by_li.is_empty(), "partial aggregate must carry the group key");

  let (param_hint_li, value_li) = param_schema_hint(&plan.slot_li, &plan.param_li);
  let col_hint_li = [ColumnHint::new(SqlType::Text)];
  let hint = SchemaHint::with_param_value(&col_hint_li, &param_hint_li, &value_li);
  let ir = plan.expr_ir();
  let compiled = compile_expr_ir(&ir, group_by_li[0], &hint, EvalPolicy::PG)
    .expect("Q29 group key must lower to TiPB");
  assert!(
    contains_sig(&compiled, ScalarFuncSig::RegexpReplaceSig),
    "TiKV DAG must contain RegExpReplace, got {compiled:?}"
  );
  Ok(())
}

#[test]
fn bpchar_equality_pushes_rtrim_selection_into_tikv() -> Result<(), Error> {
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
  let split = TiKvPushdownSplitter::<PgDialect>::new(
    plan.as_ref(),
    SplitterCtx {
      col_hint_li: vec![ColumnHint::new(SqlType::Bpchar)],
      ..SplitterCtx::default()
    },
  )
  .split(plan.root())?;

  let Some(TiKvExec::Selection { pred_li }) = split
    .exec_li
    .iter()
    .find(|exec| matches!(exec, TiKvExec::Selection { .. }))
  else {
    panic!("bpchar equality must reach TiKV Selection, got {:?}", split.exec_li);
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
  let compiled = compile_expr_ir(&plan.expr_ir(), pred_li[0], &hint, EvalPolicy::PG)
    .expect("bpchar predicate must lower to TiPB");
  assert!(
    contains_sig(&compiled, ScalarFuncSig::Rtrim),
    "bpchar predicate must use TiPB Rtrim, got {compiled:?}"
  );
  Ok(())
}
