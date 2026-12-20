//! r16p4: two-stage `COUNT(DISTINCT)` partial aggregate execution,
//! `Aggregate -> Project -> Filter -> Scan` partial input skipping, `HAVING`,
//! and `compile_dag_plan` layout checks.

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlDecimal, SqlType, TableId,
  TierPolicy, TimeoutBudget,
};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_exec::{
  DagCompileCtx, DataRow, ExecContext, LeafBuilder, PartialAggLayout, PartialStateCol, PhysExec,
  ValuesExec, compile_dag_plan, compile_rc,
};
use anydb_expr::{BinaryOp, ColumnHint, ExprId, ExprNode, FuncId};
use anydb_kv::ExecNode;
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, ExprTy, PlanId, PlanIr, PlanNode, PlanRef, ProjectItem,
  ScanNode,
  opt::{ReadStrategy, SplitterCtx, TiKvExec, TiKvPushdownSplitter},
};
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::MockRuntime;
use jiff::Timestamp;

type TestResult = Result<(), Box<dyn error::Error>>;

struct PartialLeaf {
  scan_id: PlanId,
  layout: PartialAggLayout,
  rows: Vec<DataRow>,
}

impl LeafBuilder for PartialLeaf {
  fn build_leaf(
    &mut self,
    _plan: &PlanRef<'_>,
    id: PlanId,
  ) -> anydb_exec::Result<Option<Box<PhysExec>>> {
    if id != self.scan_id {
      return Ok(None);
    }
    Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
      self.layout.out_ty.clone(),
      self.rows.clone(),
    )))))
  }

  fn partial_agg_layout(&self, scan_id: PlanId) -> Option<PartialAggLayout> {
    (scan_id == self.scan_id).then(|| self.layout.clone())
  }
}

fn ty(sql_type: SqlType) -> ExprTy {
  ExprTy {
    sql_type,
    nullable: true,
  }
}

fn push_scan(plan: &mut PlanIr, col_cnt: u32) -> Result<PlanId, Box<dyn error::Error>> {
  let start = u32::try_from(plan.col_ref_li.len())?;
  for id in 1..=col_cnt {
    plan.col_ref_li.push(ColId::new(id));
  }
  let end = u32::try_from(plan.col_ref_li.len())?;
  Ok(plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 0,
    scope_id: None,
    col_li: start..end,
    key_slot: None,
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?)
}

fn push_agg_item(
  plan: &mut PlanIr,
  func: AggFunc,
  arg: Option<ExprId>,
  distinct: bool,
) -> Result<u32, Box<dyn error::Error>> {
  let item = plan.push_agg_item(AggItem {
    func,
    arg,
    delim: None,
    distinct,
    filter: None,
    order_li: 0..0,
    within_group_dir: None,
  })?;
  Ok(plan.push_agg_ref(item)?)
}

fn run_plan(plan: PlanIr, leaf: PartialLeaf) -> Result<Vec<DataRow>, Box<dyn error::Error>> {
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

fn dec(value: i64) -> OwnedDatum {
  OwnedDatum::Numeric(SqlDecimal::from(value))
}

fn hits_table() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(1),
    name: "hits".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 1024,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "counterid", SqlType::Int4),
      ColumnMeta::new(ColId::new(2), "eventtime", SqlType::Timestamp),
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

#[test]
fn two_stage_mixed_agg_with_count_distinct_and_nulls() -> TestResult {
  // Q10/Q23 shape:
  // SELECT RegionID, SUM(Adv), COUNT(*), AVG(ResW), MIN(URL), COUNT(DISTINCT UserID)
  // GROUP BY RegionID
  let mut plan = PlanIr::new();
  let scan = push_scan(&mut plan, 5)?;
  let region = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int4))?;
  let adv = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int2))?;
  let res_w = plan.push_expr(ExprNode::Column(2), ty(SqlType::Int2))?;
  let url = plan.push_expr(ExprNode::Column(3), ty(SqlType::Text))?;
  let user = plan.push_expr(ExprNode::Column(4), ty(SqlType::Int8))?;
  let g0 = plan.push_expr_ref(region)?;
  let a0 = push_agg_item(&mut plan, AggFunc::Sum, Some(adv), false)?;
  let _a1 = push_agg_item(&mut plan, AggFunc::Count, None, false)?;
  let _a2 = push_agg_item(&mut plan, AggFunc::Avg, Some(res_w), false)?;
  let _a3 = push_agg_item(&mut plan, AggFunc::Min, Some(url), false)?;
  let a4 = push_agg_item(&mut plan, AggFunc::Count, Some(user), true)?;
  let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: scan,
    group_li: g0..g0 + 1,
    agg_li: a0..a4 + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let plan = plan.with_root(agg);

  // Wire layout from TiKV PartialAgg (GROUP BY RegionID, UserID):
  // [sum, count, avg_cnt, avg_sum, min_url, region, user]
  let layout = PartialAggLayout {
    out_ty: vec![
      SqlType::Numeric,
      SqlType::Uint8,
      SqlType::Uint8,
      SqlType::Numeric,
      SqlType::Text,
      SqlType::Int4,
      SqlType::Int8,
    ],
    agg_state_li: vec![
      PartialStateCol {
        count: 0,
        sum: 0,
        variance: None,
      },
      PartialStateCol {
        count: 1,
        sum: 0,
        variance: None,
      },
      PartialStateCol {
        count: 2,
        sum: 3,
        variance: None,
      },
      PartialStateCol {
        count: 0,
        sum: 4,
        variance: None,
      },
    ],
    group_col_li: vec![5, 6],
    group_expr_li: Vec::new(),
    streamed: false,
  };

  let rows = vec![
    // Region 1 from shard A: user 10, user NULL
    vec![
      dec(5),
      OwnedDatum::Uint8(2),
      OwnedDatum::Uint8(2),
      dec(200),
      OwnedDatum::Text("b.com".into()),
      OwnedDatum::Int4(1),
      OwnedDatum::Int8(10),
    ],
    vec![
      dec(3),
      OwnedDatum::Uint8(1),
      OwnedDatum::Uint8(1),
      dec(100),
      OwnedDatum::Text("a.com".into()),
      OwnedDatum::Int4(1),
      OwnedDatum::Null,
    ],
    // Region 1 from shard B: duplicate user 10, new user 20, duplicate NULL
    vec![
      dec(7),
      OwnedDatum::Uint8(1),
      OwnedDatum::Uint8(1),
      dec(300),
      OwnedDatum::Text("c.com".into()),
      OwnedDatum::Int4(1),
      OwnedDatum::Int8(10),
    ],
    vec![
      dec(1),
      OwnedDatum::Uint8(1),
      OwnedDatum::Uint8(1),
      dec(400),
      OwnedDatum::Text("d.com".into()),
      OwnedDatum::Int4(1),
      OwnedDatum::Int8(20),
    ],
    vec![
      dec(2),
      OwnedDatum::Uint8(1),
      OwnedDatum::Uint8(1),
      dec(200),
      OwnedDatum::Text("z.com".into()),
      OwnedDatum::Int4(1),
      OwnedDatum::Null,
    ],
    // Region 2: only NULL users -> COUNT(DISTINCT UserID) = 0
    vec![
      dec(9),
      OwnedDatum::Uint8(2),
      OwnedDatum::Uint8(2),
      dec(50),
      OwnedDatum::Text("m.com".into()),
      OwnedDatum::Int4(2),
      OwnedDatum::Null,
    ],
  ];

  let mut out = run_plan(plan, PartialLeaf { scan_id: scan, layout, rows })?;
  out.sort_by_key(|row| match &row[0] {
    OwnedDatum::Int4(v) => *v,
    _ => i32::MAX,
  });
  assert_eq!(out.len(), 2);
  // Region 1: sum=18 (bigint for smallint), count=6, avg=1200/6=200, min="a.com", count_distinct=2
  assert_eq!(out[0][0], OwnedDatum::Int4(1));
  assert_eq!(out[0][1], OwnedDatum::Int8(18));
  assert_eq!(out[0][2], OwnedDatum::Int8(6));
  assert_eq!(out[0][3], dec(200));
  assert_eq!(out[0][4], OwnedDatum::Text("a.com".into()));
  assert_eq!(out[0][5], OwnedDatum::Int8(2));
  // Region 2: sum=9 (bigint for smallint), count=2, avg=50/2=25, min="m.com", count_distinct=0
  assert_eq!(out[1][0], OwnedDatum::Int4(2));
  assert_eq!(out[1][1], OwnedDatum::Int8(9));
  assert_eq!(out[1][2], OwnedDatum::Int8(2));
  assert_eq!(out[1][3], dec(25));
  assert_eq!(out[1][4], OwnedDatum::Text("m.com".into()));
  assert_eq!(out[1][5], OwnedDatum::Int8(0));
  Ok(())
}

#[test]
fn two_stage_global_count_distinct_empty_and_in_group_key() -> TestResult {
  // Global COUNT(DISTINCT UserID) over 0 rows returns [0].
  let mut empty_plan = PlanIr::new();
  let scan = push_scan(&mut empty_plan, 1)?;
  let user = empty_plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
  let a0 = push_agg_item(&mut empty_plan, AggFunc::Count, Some(user), true)?;
  let agg = empty_plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: scan,
    group_li: 0..0,
    agg_li: a0..a0 + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let empty_plan = empty_plan.with_root(agg);
  let out = run_plan(
    empty_plan,
    PartialLeaf {
      scan_id: scan,
      layout: PartialAggLayout {
        out_ty: vec![SqlType::Int8],
        agg_state_li: Vec::new(),
        group_col_li: vec![0],
        group_expr_li: Vec::new(),
        streamed: false,
      },
      rows: Vec::new(),
    },
  )?;
  assert_eq!(out, vec![vec![OwnedDatum::Int8(0)]]);

  // Distinct column already in GROUP BY (single wire group col).
  let mut in_grp = PlanIr::new();
  let scan = push_scan(&mut in_grp, 1)?;
  let u1 = in_grp.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
  let u2 = in_grp.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
  let g0 = in_grp.push_expr_ref(u1)?;
  let a0 = push_agg_item(&mut in_grp, AggFunc::Count, Some(u2), true)?;
  let agg = in_grp.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: scan,
    group_li: g0..g0 + 1,
    agg_li: a0..a0 + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let in_grp = in_grp.with_root(agg);
  let mut out = run_plan(
    in_grp,
    PartialLeaf {
      scan_id: scan,
      layout: PartialAggLayout {
        out_ty: vec![SqlType::Int8],
        agg_state_li: Vec::new(),
        group_col_li: vec![0],
        group_expr_li: Vec::new(),
        streamed: false,
      },
      rows: vec![
        vec![OwnedDatum::Int8(42)],
        vec![OwnedDatum::Int8(42)],
        vec![OwnedDatum::Null],
      ],
    },
  )?;
  out.sort_by_key(|row| match row[0] {
    OwnedDatum::Int8(v) => v,
    _ => i64::MAX,
  });
  assert_eq!(out.len(), 2);
  assert_eq!(out[0], vec![OwnedDatum::Int8(42), OwnedDatum::Int8(1)]);
  assert_eq!(out[1], vec![OwnedDatum::Null, OwnedDatum::Int8(0)]);
  Ok(())
}

#[test]
fn partial_agg_steps_through_project_and_filter_and_compiles_dag() -> TestResult {
  // Q43 shape end-to-end: split -> compile_dag_plan -> local AggregateExec.
  let mut plan = PlanIr::new();
  let scan = push_scan(&mut plan, 2)?;
  let cid = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int4))?;
  let c62 = plan.push_expr(ExprNode::Int4(62), ty(SqlType::Int4))?;
  let pred = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: cid,
      right: c62,
    },
    ty(SqlType::Bool),
  )?;
  let filter = plan.push_node(PlanNode::Filter { input: scan, pred })?;
  let unit = plan.push_expr(ExprNode::Text("minute"), ty(SqlType::Text))?;
  let ts = plan.push_expr(ExprNode::Column(1), ty(SqlType::Timestamp))?;
  let arg_start = u32::try_from(plan.expr_arg_li.len())?;
  plan.expr_arg_li.push(unit);
  plan.expr_arg_li.push(ts);
  let arg_end = u32::try_from(plan.expr_arg_li.len())?;
  let trunc = plan.push_expr(
    ExprNode::FuncCall {
      id: FuncId::DateTruncTs,
      arg_li: arg_start..arg_end,
    },
    ty(SqlType::Timestamp),
  )?;
  plan.project_item_li.push(ProjectItem {
    expr: trunc,
    name_id: 0,
  });
  let proj = plan.push_node(PlanNode::Project {
    input: filter,
    item_li: 0..1,
  })?;
  let grp = plan.push_expr(ExprNode::Column(0), ty(SqlType::Timestamp))?;
  let g0 = plan.push_expr_ref(grp)?;
  let a0 = push_agg_item(&mut plan, AggFunc::Count, None, false)?;
  let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: proj,
    group_li: g0..g0 + 1,
    agg_li: a0..a0 + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let plan = plan.with_root(agg);

  let table = hits_table();
  let ctx = SplitterCtx {
    col_hint_li: vec![ColumnHint::new(SqlType::Int4), ColumnHint::new(SqlType::Timestamp)],
    ..SplitterCtx::default()
  };
  let mut split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), ctx).split(plan.root)?;
  let partial_exec = split
    .exec_li
    .iter()
    .find(|e| matches!(e, TiKvExec::PartialAgg { .. }))
    .ok_or("expected PartialAgg")?;
  let logical_cnt = match partial_exec {
    TiKvExec::PartialAgg {
      group_by_li,
      agg_li,
      ..
    } => group_by_li.len() + agg_li.len(),
    _ => 0,
  };
  split.output_offset_li = (0..u32::try_from(logical_cnt)?).collect();
  split.read = ReadStrategy::store_batch();
  let compiled = compile_dag_plan::<PgDialect>(&plan, &split, DagCompileCtx::new(&table))?;
  assert!(matches!(compiled.plan.root, ExecNode::Aggregation { .. }));
  let layout = compiled.partial_agg.ok_or("expected PartialAggLayout")?;
  assert_eq!(layout.out_ty, vec![SqlType::Uint8, SqlType::Timestamp]);
  assert_eq!(layout.group_col_li, vec![1]);

  let stamp = Timestamp::from_microsecond(60_000_000)?;
  let out = run_plan(
    plan,
    PartialLeaf {
      scan_id: scan,
      layout,
      rows: vec![
        vec![OwnedDatum::Uint8(4), OwnedDatum::Timestamp(stamp)],
        vec![OwnedDatum::Uint8(6), OwnedDatum::Timestamp(stamp)],
      ],
    },
  )?;
  assert_eq!(
    out,
    vec![vec![OwnedDatum::Timestamp(stamp), OwnedDatum::Int8(10)]]
  );
  Ok(())
}
