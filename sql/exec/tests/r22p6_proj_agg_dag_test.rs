#![recursion_limit = "256"]

//! r22p6: partial-aggregate splitter and end-to-end mixed
//! `AVG`/`SUM`/`COUNT`/`MIN`/`MAX` parity with unpushed execution.

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{ColId, OwnedDatum, SqlDecimal, SqlType, TableId, TierPolicy, TimeoutBudget};
use anydb_exec::{
  DataRow, ExecContext, LeafBuilder, PartialAggLayout, PartialStateCol, PhysExec, ValuesExec,
  compile_rc,
};
use anydb_expr::{BinaryOp, ColumnHint, ExprId, ExprNode, FuncId};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, BoundValue, ExprTy, PlanId, PlanIr, PlanNode, PlanRef,
  ProjectItem, ScanNode, Slot,
  opt::{PushdownSplitter, ScanPushdown, SplitterCtx},
};
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

struct Leaf {
  scan_id: PlanId,
  out_ty: Vec<SqlType>,
  rows: Vec<DataRow>,
  layout: Option<PartialAggLayout>,
}

impl LeafBuilder<ScopedMemKvStore> for Leaf {
  fn build_leaf(
    &mut self,
    _plan: &PlanRef<'_>,
    id: PlanId,
  ) -> anydb_exec::Result<Option<Box<PhysExec<ScopedMemKvStore>>>> {
    if id != self.scan_id {
      return Ok(None);
    }
    Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
      self.out_ty.clone(),
      self.rows.clone(),
    )))))
  }

  fn partial_agg_layout(&self, scan_id: PlanId) -> Option<PartialAggLayout> {
    (scan_id == self.scan_id)
      .then(|| self.layout.clone())
      .flatten()
  }
}

fn ty(sql_type: SqlType) -> ExprTy {
  ExprTy {
    sql_type,
    nullable: true,
  }
}

fn push_bin(
  plan: &mut PlanIr,
  op: BinaryOp,
  left: ExprId,
  right: ExprId,
  sql_type: SqlType,
) -> Result<ExprId, Box<dyn error::Error>> {
  Ok(plan.push_expr(ExprNode::Binary { op, left, right }, ty(sql_type))?)
}

fn push_agg_item(
  plan: &mut PlanIr,
  func: AggFunc,
  arg: Option<ExprId>,
) -> Result<u32, Box<dyn error::Error>> {
  let item = plan.push_agg_item(AggItem {
    func,
    arg,
    delim: None,
    distinct: false,
    filter: None,
    order_li: 0..0,
    within_group_dir: None,
  })?;
  Ok(plan.push_agg_ref(item)?)
}

fn run_plan(plan: PlanIr, leaf: Leaf) -> Result<Vec<DataRow>, Box<dyn error::Error>> {
  let mut exec = compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(
    Rc::new(plan),
    Rc::new(RefCell::new(leaf)),
  )?;
  let rt = MockRuntime::new()?;
  let mut ctx =
    ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
  rt.block_on(async move {
    let mut out = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      out.extend(chunk.row_iter());
    }
    Ok::<_, Box<dyn error::Error>>(out)
  })
}

type BuiltPlan = Result<(PlanIr, PlanId), Box<dyn error::Error>>;

fn build_q1_plan() -> BuiltPlan {
  let mut plan = PlanIr::new();
  for id in 1..=7 {
    plan.col_ref_li.push(ColId::new(id));
  }
  let scan = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 0,
    col_li: 0..7,
    key_slot: None,
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  let shipdate = plan.push_expr(ExprNode::Column(0), ty(SqlType::Date))?;
  let cutoff_slot = plan.push_slot(Slot::Literal(BoundValue::Date(10_471)))?;
  let cutoff = plan.push_expr(ExprNode::Param(cutoff_slot), ty(SqlType::Date))?;
  let pred = push_bin(&mut plan, BinaryOp::Le, shipdate, cutoff, SqlType::Bool)?;
  let filter = plan.push_node(PlanNode::Filter { input: scan, pred })?;

  // Project drops shipdate (slot 0) so every column shifts down by 1.
  let s_flag = plan.push_expr(ExprNode::Column(1), ty(SqlType::Text))?;
  let s_status = plan.push_expr(ExprNode::Column(2), ty(SqlType::Text))?;
  let s_qty = plan.push_expr(ExprNode::Column(3), ty(SqlType::Numeric))?;
  let s_price = plan.push_expr(ExprNode::Column(4), ty(SqlType::Numeric))?;
  let s_disc = plan.push_expr(ExprNode::Column(5), ty(SqlType::Numeric))?;
  let s_tax = plan.push_expr(ExprNode::Column(6), ty(SqlType::Numeric))?;
  for expr in [s_flag, s_status, s_qty, s_price, s_disc, s_tax] {
    plan.project_item_li.push(ProjectItem { expr, name_id: 0 });
  }
  let proj = plan.push_node(PlanNode::Project {
    input: filter,
    item_li: 0..6,
  })?;

  let p_flag = plan.push_expr(ExprNode::Column(0), ty(SqlType::Text))?;
  let p_status = plan.push_expr(ExprNode::Column(1), ty(SqlType::Text))?;
  let p_qty = plan.push_expr(ExprNode::Column(2), ty(SqlType::Numeric))?;
  let p_price = plan.push_expr(ExprNode::Column(3), ty(SqlType::Numeric))?;
  let p_disc = plan.push_expr(ExprNode::Column(4), ty(SqlType::Numeric))?;
  let p_tax = plan.push_expr(ExprNode::Column(5), ty(SqlType::Numeric))?;
  let one = plan.push_expr(ExprNode::Int4(1), ty(SqlType::Int4))?;
  let one_minus_disc = push_bin(&mut plan, BinaryOp::Sub, one, p_disc, SqlType::Numeric)?;
  let disc_price = push_bin(
    &mut plan,
    BinaryOp::Mul,
    p_price,
    one_minus_disc,
    SqlType::Numeric,
  )?;
  let one_plus_tax = push_bin(&mut plan, BinaryOp::Add, one, p_tax, SqlType::Numeric)?;
  let charge = push_bin(
    &mut plan,
    BinaryOp::Mul,
    disc_price,
    one_plus_tax,
    SqlType::Numeric,
  )?;

  let g0 = plan.push_expr_ref(p_flag)?;
  let g1 = plan.push_expr_ref(p_status)?;
  let a0 = push_agg_item(&mut plan, AggFunc::Sum, Some(p_qty))?;
  let _a1 = push_agg_item(&mut plan, AggFunc::Sum, Some(p_price))?;
  let _a2 = push_agg_item(&mut plan, AggFunc::Sum, Some(disc_price))?;
  let _a3 = push_agg_item(&mut plan, AggFunc::Sum, Some(charge))?;
  let _a4 = push_agg_item(&mut plan, AggFunc::Avg, Some(p_qty))?;
  let _a5 = push_agg_item(&mut plan, AggFunc::Avg, Some(p_price))?;
  let _a6 = push_agg_item(&mut plan, AggFunc::Avg, Some(p_disc))?;
  let a7 = push_agg_item(&mut plan, AggFunc::Count, None)?;
  let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: proj,
    group_li: g0..g1 + 1,
    agg_li: a0..a7 + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  Ok((plan.with_root(agg), scan))
}

#[test]
fn q1_partial_agg_parity_between_unpushed_and_merged_layouts() -> TestResult {
  let (plan, scan_id) = build_q1_plan()?;
  let hints = vec![
    ColumnHint::new(SqlType::Date),
    ColumnHint::new(SqlType::Text),
    ColumnHint::new(SqlType::Text),
    ColumnHint::numeric(15, 2),
    ColumnHint::numeric(15, 2),
    ColumnHint::numeric(15, 2),
    ColumnHint::numeric(15, 2),
  ];
  let split = PushdownSplitter::<PgDialect>::new(
    plan.as_ref(),
    SplitterCtx {
      col_hint_li: hints,
      ..SplitterCtx::default()
    },
  )
  .split(plan.root)?;
  let partial = split
    .exec_li
    .iter()
    .find_map(|exec| match exec {
      ScanPushdown::PartialAgg {
        group_by_li,
        agg_li,
        ..
      } => Some((group_by_li, agg_li)),
      _ => None,
    })
    .ok_or("expected PartialAgg")?;
  assert_eq!(partial.0.len(), 2);
  assert_eq!(partial.1.len(), 8);
  let layout = PartialAggLayout {
    out_ty: vec![
      SqlType::Numeric,
      SqlType::Numeric,
      SqlType::Numeric,
      SqlType::Numeric,
      SqlType::Uint8,
      SqlType::Numeric,
      SqlType::Uint8,
      SqlType::Numeric,
      SqlType::Uint8,
      SqlType::Numeric,
      SqlType::Uint8,
      SqlType::Text,
      SqlType::Text,
    ],
    agg_state_li: vec![
      PartialStateCol {
        count: 0,
        sum: 0,
        variance: None,
      },
      PartialStateCol {
        count: 0,
        sum: 1,
        variance: None,
      },
      PartialStateCol {
        count: 0,
        sum: 2,
        variance: None,
      },
      PartialStateCol {
        count: 0,
        sum: 3,
        variance: None,
      },
      PartialStateCol {
        count: 4,
        sum: 5,
        variance: None,
      },
      PartialStateCol {
        count: 6,
        sum: 7,
        variance: None,
      },
      PartialStateCol {
        count: 8,
        sum: 9,
        variance: None,
      },
      PartialStateCol {
        count: 10,
        sum: 0,
        variance: None,
      },
    ],
    group_col_li: vec![11, 12],
    group_expr_li: Vec::new(),
    streamed: false,
  };

  // Verify exact parity between unpushed execution and merged multi-region PartialAgg execution.
  let d = |v: i128, scale: i16| OwnedDatum::Numeric(SqlDecimal::small(v, scale));
  let raw_rows = vec![
    // Region 1
    vec![
      OwnedDatum::Date(10_000),
      OwnedDatum::Text("A".into()),
      OwnedDatum::Text("F".into()),
      d(1000, 2),  // 10.00
      d(10000, 2), // 100.00
      d(5, 2),     // 0.05
      d(8, 2),     // 0.08
    ],
    vec![
      OwnedDatum::Date(10_000),
      OwnedDatum::Text("A".into()),
      OwnedDatum::Text("F".into()),
      OwnedDatum::Null,
      d(20000, 2), // 200.00
      d(10, 2),    // 0.10
      d(4, 2),     // 0.04
    ],
    // Filtered out by l_shipdate <= 10471
    vec![
      OwnedDatum::Date(11_000),
      OwnedDatum::Text("A".into()),
      OwnedDatum::Text("F".into()),
      d(99900, 2),
      d(99900, 2),
      d(50, 2),
      d(50, 2),
    ],
    // Region 2
    vec![
      OwnedDatum::Date(10_100),
      OwnedDatum::Text("A".into()),
      OwnedDatum::Text("F".into()),
      d(2000, 2), // 20.00
      d(5000, 2), // 50.00
      d(0, 2),    // 0.00
      d(10, 2),   // 0.10
    ],
  ];
  let unpushed = run_plan(
    plan.clone(),
    Leaf {
      scan_id,
      out_ty: vec![
        SqlType::Date,
        SqlType::Text,
        SqlType::Text,
        SqlType::Numeric,
        SqlType::Numeric,
        SqlType::Numeric,
        SqlType::Numeric,
      ],
      rows: raw_rows,
      layout: None,
    },
  )?;

  // Region 1 partial (first 2 matching rows):
  //   qty: count=1, sum=10.00
  //   price: count=2, sum=300.00
  //   disc_price: 100*0.95 + 200*0.90 = 95.00 + 180.00 = 275.00
  //   charge: 95*1.08 + 180*1.04 = 102.60 + 187.20 = 289.80
  //   disc: count=2, sum=0.15
  // Region 2 partial (last matching row):
  //   qty: count=1, sum=20.00
  //   price: count=1, sum=50.00
  //   disc_price: 50.00
  //   charge: 55.00
  //   disc: count=1, sum=0.00
  let partial_rows = vec![
    vec![
      d(1000, 2),
      d(30000, 2),
      d(2750000, 4),
      d(289800000, 6),
      OwnedDatum::Uint8(1),
      d(1000, 2),
      OwnedDatum::Uint8(2),
      d(30000, 2),
      OwnedDatum::Uint8(2),
      d(15, 2),
      OwnedDatum::Uint8(2),
      OwnedDatum::Text("A".into()),
      OwnedDatum::Text("F".into()),
    ],
    vec![
      d(2000, 2),
      d(5000, 2),
      d(500000, 4),
      d(55000000, 6),
      OwnedDatum::Uint8(1),
      d(2000, 2),
      OwnedDatum::Uint8(1),
      d(5000, 2),
      OwnedDatum::Uint8(1),
      d(0, 2),
      OwnedDatum::Uint8(1),
      OwnedDatum::Text("A".into()),
      OwnedDatum::Text("F".into()),
    ],
  ];
  let merged = run_plan(
    plan,
    Leaf {
      scan_id,
      out_ty: layout.out_ty.clone(),
      rows: partial_rows,
      layout: Some(layout),
    },
  )?;
  // Assert exact parity between unpushed execution and merged multi-region PartialAgg execution.
  assert_eq!(merged, unpushed);
  Ok(())
}

#[test]
fn splitter_keeps_non_pushable_random_agg_local() -> TestResult {
  let mut plan = PlanIr::new();
  plan.col_ref_li.push(ColId::new(1));
  plan.col_ref_li.push(ColId::new(2));
  let scan = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 0,
    col_li: 0..2,
    key_slot: None,
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  let s1 = plan.push_expr(ExprNode::Column(1), ty(SqlType::Numeric))?;
  plan.project_item_li.push(ProjectItem {
    expr: s1,
    name_id: 0,
  });
  let proj = plan.push_node(PlanNode::Project {
    input: scan,
    item_li: 0..1,
  })?;
  let p0 = plan.push_expr(ExprNode::Column(0), ty(SqlType::Numeric))?;
  let rand = plan.push_expr(
    ExprNode::FuncCall {
      id: FuncId::Random,
      arg_li: 0..0,
    },
    ty(SqlType::Float8),
  )?;
  let bad = push_bin(&mut plan, BinaryOp::Mul, p0, rand, SqlType::Float8)?;
  let a0 = push_agg_item(&mut plan, AggFunc::Sum, Some(bad))?;
  let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: proj,
    group_li: 0..0,
    agg_li: a0..a0 + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let plan = plan.with_root(agg);
  let split =
    PushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default()).split(plan.root)?;
  assert!(
    !split
      .exec_li
      .iter()
      .any(|op| matches!(op, ScanPushdown::PartialAgg { .. }))
  );
  Ok(())
}
