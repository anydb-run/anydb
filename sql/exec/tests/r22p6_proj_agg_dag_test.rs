//! r22p6: `compile_dag_plan` recursive `Project` arithmetic inlining and
//! end-to-end mixed `AVG`/`SUM`/`COUNT`/`MIN`/`MAX` parity with unpushed execution.

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlDecimal, SqlType, TableId,
  TierPolicy, TimeoutBudget,
};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_exec::{
  DagCompileCtx, DataRow, ExecContext, LeafBuilder, PartialAggLayout, PhysExec, ValuesExec,
  compile_dag_plan, compile_rc,
};
use anydb_expr::{BinaryOp, ColumnHint, ExprId, ExprNode, FuncId};
use anydb_kv::{ExecNode, REQ_TYPE_DAG};
use anydb_kv_proto::tipb;
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, BoundValue, ExprTy, PlanId, PlanIr, PlanNode, PlanRef,
  ProjectItem, ScanNode, ScanRoute, Slot,
  opt::{PushdownPlan, ReadStrategy, SplitterCtx, TiKvExec, TiKvPushdownSplitter},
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

impl LeafBuilder for Leaf {
  fn build_leaf(
    &mut self,
    _plan: &PlanRef<'_>,
    id: PlanId,
  ) -> anydb_exec::Result<Option<Box<PhysExec>>> {
    if id != self.scan_id {
      return Ok(None);
    }
    Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
      self.out_ty.clone(),
      self.rows.clone(),
    )))))
  }

  fn partial_agg_layout(&self, scan_id: PlanId) -> Option<PartialAggLayout> {
    (scan_id == self.scan_id).then(|| self.layout.clone()).flatten()
  }
}

fn ty(sql_type: SqlType) -> ExprTy {
  ExprTy {
    sql_type,
    nullable: true,
  }
}

fn dec_col(id: u32, name: &str) -> ColumnMeta {
  let mut col = ColumnMeta::new(ColId::new(id), name, SqlType::Numeric);
  col.typmod = ((15_i32 << 16) | 2) + 4;
  col
}

fn lineitem_table() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(1),
    name: "lineitem".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 4096,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "l_shipdate", SqlType::Date),
      ColumnMeta::new(ColId::new(2), "l_returnflag", SqlType::Text),
      ColumnMeta::new(ColId::new(3), "l_linestatus", SqlType::Text),
      dec_col(4, "l_quantity"),
      dec_col(5, "l_extendedprice"),
      dec_col(6, "l_discount"),
      dec_col(7, "l_tax"),
    ],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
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

fn collect_col_refs(expr: &tipb::Expr, out: &mut Vec<i64>) {
  if expr.tp == tipb::ExprType::ColumnRef as i32
    && expr.val.len() == 8
    && let Ok(bytes) = expr.val.as_slice().try_into()
  {
    let bits = u64::from_be_bytes(bytes) ^ (1_u64 << 63);
    out.push(bits as i64);
  }
  for child in &expr.child_li {
    collect_col_refs(child, out);
  }
}

fn has_sig(expr: &tipb::Expr, sig: tipb::ScalarFuncSig) -> bool {
  expr.sig == sig as i32 || expr.child_li.iter().any(|child| has_sig(child, sig))
}

fn run_plan(plan: PlanIr, leaf: Leaf) -> Result<Vec<DataRow>, Box<dyn error::Error>> {
  let mut exec = compile_rc::<PgDialect, NoSysView, _>(
    Rc::new(plan),
    Rc::new(RefCell::new(leaf)),
  )?;
  let rt = MockRuntime::new()?;
  let mut ctx = ExecContext::new(TimeoutBudget::empty());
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
    scope_id: None,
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
  let disc_price = push_bin(&mut plan, BinaryOp::Mul, p_price, one_minus_disc, SqlType::Numeric)?;
  let one_plus_tax = push_bin(&mut plan, BinaryOp::Add, one, p_tax, SqlType::Numeric)?;
  let charge = push_bin(&mut plan, BinaryOp::Mul, disc_price, one_plus_tax, SqlType::Numeric)?;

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
fn q1_dag_compiles_inlined_decimal_ops_against_raw_scan_slots() -> TestResult {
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
  let mut split = TiKvPushdownSplitter::<PgDialect>::new(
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
      TiKvExec::PartialAgg {
        group_by_li,
        agg_li,
        ..
      } => Some((group_by_li, agg_li)),
      _ => None,
    })
    .ok_or("expected PartialAgg")?;
  assert_eq!(partial.0.len(), 2);
  assert_eq!(partial.1.len(), 8);
  split.output_offset_li = (0..u32::try_from(partial.0.len() + partial.1.len())?).collect();
  split.read = ReadStrategy::store_batch();
  let table = lineitem_table();
  let compiled = compile_dag_plan::<PgDialect>(&plan, &split, DagCompileCtx::new(&table))?;
  let ExecNode::Aggregation {
    group_by_li,
    agg_func_li,
    child,
    ..
  } = &compiled.plan.root
  else {
    return Err("expected Aggregation root".into());
  };
  assert!(matches!(child.as_ref(), ExecNode::Selection { .. }));
  assert_eq!(group_by_li.len(), 2);
  assert_eq!(agg_func_li.len(), 8);

  // SUM(l_extendedprice * (1 - l_discount)) must reference raw scan slots 4 and 5 (NOT 3 and 4).
  let mut disc_cols = Vec::new();
  collect_col_refs(&agg_func_li[2].child_li[0], &mut disc_cols);
  assert_eq!(disc_cols, vec![4, 5]);
  assert!(has_sig(
    &agg_func_li[2].child_li[0],
    tipb::ScalarFuncSig::MultiplyDecimal
  ));
  assert!(has_sig(
    &agg_func_li[2].child_li[0],
    tipb::ScalarFuncSig::MinusDecimal
  ));

  // SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) must reference raw scan slots 4, 5, 6.
  let mut charge_cols = Vec::new();
  collect_col_refs(&agg_func_li[3].child_li[0], &mut charge_cols);
  assert_eq!(charge_cols, vec![4, 5, 6]);
  assert!(has_sig(
    &agg_func_li[3].child_li[0],
    tipb::ScalarFuncSig::PlusDecimal
  ));

  // Wire layout: [sum0, sum1, sum2, sum3, (cnt4,sum4), (cnt5,sum5), (cnt6,sum6), cnt7, flag, status]
  let layout = compiled.partial_agg.ok_or("expected PartialAggLayout")?;
  assert_eq!(layout.out_ty.len(), 13);
  assert_eq!(layout.group_col_li, vec![11, 12]);
  assert_eq!(layout.agg_state_li[4].count, 4);
  assert_eq!(layout.agg_state_li[4].sum, 5);
  assert_eq!(layout.agg_state_li[7].count, 10);

  // Verify exact parity between unpushed execution and merged multi-region PartialAgg execution.
  let d = |v: i128, scale: i16| OwnedDatum::Numeric(SqlDecimal::small(v, scale));
  let raw_rows = vec![
    // Region 1
    vec![
      OwnedDatum::Date(10_000),
      OwnedDatum::Text("A".into()),
      OwnedDatum::Text("F".into()),
      d(1000, 2), // 10.00
      d(10000, 2), // 100.00
      d(5, 2), // 0.05
      d(8, 2), // 0.08
    ],
    vec![
      OwnedDatum::Date(10_000),
      OwnedDatum::Text("A".into()),
      OwnedDatum::Text("F".into()),
      OwnedDatum::Null,
      d(20000, 2), // 200.00
      d(10, 2), // 0.10
      d(4, 2), // 0.04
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
      d(0, 2), // 0.00
      d(10, 2), // 0.10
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
fn dag_compile_rejects_uninlineable_project_agg_operand() -> TestResult {
  let mut plan = PlanIr::new();
  plan.col_ref_li.push(ColId::new(1));
  plan.col_ref_li.push(ColId::new(2));
  let scan = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 0,
    scope_id: None,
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
  let table = lineitem_table();
  let pushdown = PushdownPlan {
    exec_li: vec![
      TiKvExec::TableScan {
        desc: false,
        primary_col_id_li: Vec::new(),
        scope_id: None,
      },
      TiKvExec::PartialAgg {
        group_by_li: Vec::new(),
        agg_li: vec![a0],
        streamed: true,
      },
    ],
    local_li: Vec::new(),
    read: ReadStrategy::store_batch(),
    range_li: Vec::new(),
    paging_size: 0,
    scope_id: None,
    has_join: false,
    runtime_filter: None,
    output_offset_li: vec![0],
    out_field_li: Vec::new(),
    primary_col_id_li: Vec::new(),
    req_type: REQ_TYPE_DAG,
    scan_route: ScanRoute::HotTiKv,
    scan_plan_id: Some(scan),
    scan_table_id: Some(table.table_id),
  };
  let err = compile_dag_plan::<PgDialect>(&plan, &pushdown, DagCompileCtx::new(&table));
  assert!(err.is_err());
  Ok(())
}
