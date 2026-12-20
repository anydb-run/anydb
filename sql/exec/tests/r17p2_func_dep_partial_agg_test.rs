//! r17p2: functional-dependency reduced `PartialAgg` local merge, derived
//! column restoration, `HAVING` ordering, and `i32::MIN` overflow checks.

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy,
  TimeoutBudget,
};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_exec::{
  DagCompileCtx, DataRow, ExecContext, LeafBuilder, PartialAggLayout, PartialStateCol, PhysExec,
  ValuesExec, compile_dag_plan, compile_rc,
};
use anydb_expr::{BinaryOp, ColumnHint, ExprId, ExprNode};
use anydb_kv::{ExecNode, REQ_TYPE_DAG};
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, ExprTy, PlanId, PlanIr, PlanNode, PlanRef, ProjectItem,
  ScanNode, ScanRoute, Slot,
  opt::{PushdownPlan, ReadStrategy, SplitterCtx, TiKvExec, TiKvPushdownSplitter},
};
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::MockRuntime;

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

fn push_sub_const(plan: &mut PlanIr, col_expr: ExprId, rhs: i32) -> Result<ExprId, Box<dyn error::Error>> {
  let c = plan.push_expr(ExprNode::Int4(rhs), ty(SqlType::Int4))?;
  Ok(plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Sub,
      left: col_expr,
      right: c,
    },
    ty(SqlType::Int4),
  )?)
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

fn hits_table() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(1),
    name: "hits".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 2048,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "clientip", SqlType::Int4),
      ColumnMeta::new(ColId::new(2), "userid", SqlType::Int8),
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
fn q36_end_to_end_merges_regions_and_restores_derived_cols() -> TestResult {
  let mut plan = PlanIr::new();
  let scan = push_scan(&mut plan, 1)?;
  let ip = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int4))?;
  let s1 = push_sub_const(&mut plan, ip, 1)?;
  let s2 = push_sub_const(&mut plan, ip, 2)?;
  let s3 = push_sub_const(&mut plan, ip, 3)?;
  let g0 = plan.push_expr_ref(ip)?;
  let _g1 = plan.push_expr_ref(s1)?;
  let _g2 = plan.push_expr_ref(s2)?;
  let g3 = plan.push_expr_ref(s3)?;
  let a0 = push_agg_item(&mut plan, AggFunc::Count, None, false)?;
  let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: scan,
    group_li: g0..g3 + 1,
    agg_li: a0..a0 + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let plan = plan.with_root(agg);

  let table = hits_table();
  let ctx = SplitterCtx {
    col_hint_li: vec![ColumnHint::new(SqlType::Int4)],
    ..SplitterCtx::default()
  };
  let mut split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), ctx).split(plan.root)?;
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
  assert_eq!(partial.0.as_slice(), &[ip]);
  split.output_offset_li = (0..u32::try_from(partial.0.len() + partial.1.len())?).collect();
  split.read = ReadStrategy::store_batch();
  let compiled = compile_dag_plan::<PgDialect>(&plan, &split, DagCompileCtx::new(&table))?;
  assert!(matches!(compiled.plan.root, ExecNode::Aggregation { .. }));
  let layout = compiled.partial_agg.ok_or("expected PartialAggLayout")?;
  assert_eq!(layout.out_ty, vec![SqlType::Uint8, SqlType::Int4]);
  assert_eq!(layout.group_col_li, vec![1]);

  let mut out = run_plan(
    plan,
    PartialLeaf {
      scan_id: scan,
      layout,
      rows: vec![
        vec![OwnedDatum::Uint8(3), OwnedDatum::Int4(100)],
        vec![OwnedDatum::Uint8(4), OwnedDatum::Int4(100)],
        vec![OwnedDatum::Uint8(2), OwnedDatum::Int4(50)],
        vec![OwnedDatum::Uint8(5), OwnedDatum::Null],
      ],
    },
  )?;
  out.sort_by_key(|row| match row[0] {
    OwnedDatum::Int4(v) => v,
    _ => i32::MAX,
  });
  assert_eq!(
    out,
    vec![
      vec![
        OwnedDatum::Int4(50),
        OwnedDatum::Int4(49),
        OwnedDatum::Int4(48),
        OwnedDatum::Int4(47),
        OwnedDatum::Int8(2),
      ],
      vec![
        OwnedDatum::Int4(100),
        OwnedDatum::Int4(99),
        OwnedDatum::Int4(98),
        OwnedDatum::Int4(97),
        OwnedDatum::Int8(7),
      ],
      vec![
        OwnedDatum::Null,
        OwnedDatum::Null,
        OwnedDatum::Null,
        OwnedDatum::Null,
        OwnedDatum::Int8(5),
      ],
    ]
  );
  Ok(())
}

#[test]
fn having_runs_after_derived_col_restore_and_i32_min_overflows() -> TestResult {
  // Plan with `HAVING COUNT(*) > 5` and `ClientIP - 1`.
  type BuiltPlan = Result<(PlanIr, PlanId, ExprId), Box<dyn error::Error>>;
  let build_having_plan = |having_count_gt: i64| -> BuiltPlan {
    let mut plan = PlanIr::new();
    let scan = push_scan(&mut plan, 1)?;
    let ip = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int4))?;
    let s1 = push_sub_const(&mut plan, ip, 1)?;
    let g0 = plan.push_expr_ref(ip)?;
    let g1 = plan.push_expr_ref(s1)?;
    let a0 = push_agg_item(&mut plan, AggFunc::Count, None, false)?;
    let slot_idx = u32::try_from(plan.slot_li.len())?;
    plan.slot_li.push(Slot::Aggregate(a0));
    let cnt_expr = plan.push_expr(ExprNode::Param(slot_idx), ty(SqlType::Int8))?;
    let thresh = plan.push_expr(ExprNode::Int8(having_count_gt), ty(SqlType::Int8))?;
    let having = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Gt,
        left: cnt_expr,
        right: thresh,
      },
      ty(SqlType::Bool),
    )?;
    let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
      input: scan,
      group_li: g0..g1 + 1,
      agg_li: a0..a0 + 1,
      having: Some(having),
      grouping_set_li: Vec::new(),
    })))?;
    Ok((plan.with_root(agg), scan, ip))
  };

  // Normal HAVING filter keeps only group 100 (count 7 > 5).
  let (plan, scan, ip_expr) = build_having_plan(5)?;
  let layout = PartialAggLayout {
    out_ty: vec![SqlType::Uint8, SqlType::Int4],
    agg_state_li: vec![PartialStateCol {
      count: 0,
      sum: 0,
      variance: None,
    }],
    group_col_li: vec![1],
    group_expr_li: vec![ip_expr],
    streamed: false,
  };
  let out = run_plan(
    plan,
    PartialLeaf {
      scan_id: scan,
      layout: layout.clone(),
      rows: vec![
        vec![OwnedDatum::Uint8(3), OwnedDatum::Int4(100)],
        vec![OwnedDatum::Uint8(4), OwnedDatum::Int4(100)],
        vec![OwnedDatum::Uint8(2), OwnedDatum::Int4(50)],
      ],
    },
  )?;
  assert_eq!(
    out,
    vec![vec![
      OwnedDatum::Int4(100),
      OwnedDatum::Int4(99),
      OwnedDatum::Int8(7),
    ]]
  );

  // `i32::MIN` row MUST raise overflow error even when HAVING COUNT(*) > 100
  // would eliminate the group.
  let (overflow_plan, overflow_scan, overflow_ip) = build_having_plan(100)?;
  let overflow_layout = PartialAggLayout {
    group_expr_li: vec![overflow_ip],
    ..layout
  };
  let err = run_plan(
    overflow_plan,
    PartialLeaf {
      scan_id: overflow_scan,
      layout: overflow_layout,
      rows: vec![
        vec![OwnedDatum::Uint8(1), OwnedDatum::Int4(i32::MIN)],
        vec![OwnedDatum::Uint8(200), OwnedDatum::Int4(42)],
      ],
    },
  );
  assert!(err.is_err());
  let msg = err.err().map(|e| e.to_string()).unwrap_or_default().to_ascii_lowercase();
  assert!(
    msg.contains("out of range") || msg.contains("overflow"),
    "unexpected overflow error message: {msg}"
  );
  Ok(())
}

#[test]
fn inlined_project_shifted_slot_and_count_distinct_work() -> TestResult {
  // Scan has `[unused(int4), ip(int4), userid(int8)]`.
  // Project outputs `[ip(scan 1), ip - 1(scan 1 - 1), ip - 2(scan 1 - 2)]`.
  // Aggregate groups by Project outputs `[0, 1, 2]` with `COUNT(*)` and
  // `COUNT(DISTINCT userid(scan 2))`.
  let mut plan = PlanIr::new();
  let scan = push_scan(&mut plan, 3)?;
  let ip_scan = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int4))?;
  let s1 = push_sub_const(&mut plan, ip_scan, 1)?;
  let s2 = push_sub_const(&mut plan, ip_scan, 2)?;
  let user_scan = plan.push_expr(ExprNode::Column(2), ty(SqlType::Int8))?;
  plan.project_item_li.push(ProjectItem {
    expr: ip_scan,
    name_id: 0,
  });
  plan.project_item_li.push(ProjectItem {
    expr: s1,
    name_id: 0,
  });
  plan.project_item_li.push(ProjectItem {
    expr: s2,
    name_id: 0,
  });
  plan.project_item_li.push(ProjectItem {
    expr: user_scan,
    name_id: 0,
  });
  let proj = plan.push_node(PlanNode::Project {
    input: scan,
    item_li: 0..4,
  })?;
  let g0 = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int4))?;
  let g1 = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int4))?;
  let g2 = plan.push_expr(ExprNode::Column(2), ty(SqlType::Int4))?;
  let gr0 = plan.push_expr_ref(g0)?;
  let _gr1 = plan.push_expr_ref(g1)?;
  let gr2 = plan.push_expr_ref(g2)?;
  let user = plan.push_expr(ExprNode::Column(3), ty(SqlType::Int8))?;
  let a0 = push_agg_item(&mut plan, AggFunc::Count, None, false)?;
  let a1 = push_agg_item(&mut plan, AggFunc::Count, Some(user), true)?;
  let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: proj,
    group_li: gr0..gr2 + 1,
    agg_li: a0..a1 + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let plan = plan.with_root(agg);

  // Wire layout: `[count, ip, userid]`
  let layout = PartialAggLayout {
    out_ty: vec![SqlType::Uint8, SqlType::Int4, SqlType::Int8],
    agg_state_li: vec![PartialStateCol {
      count: 0,
      sum: 0,
      variance: None,
    }],
    group_col_li: vec![1, 2],
    group_expr_li: vec![ip_scan, user_scan],
    streamed: false,
  };
  let out = run_plan(
    plan,
    PartialLeaf {
      scan_id: scan,
      layout,
      rows: vec![
        vec![OwnedDatum::Uint8(2), OwnedDatum::Int4(10), OwnedDatum::Int8(7)],
        vec![OwnedDatum::Uint8(3), OwnedDatum::Int4(10), OwnedDatum::Int8(7)],
        vec![OwnedDatum::Uint8(1), OwnedDatum::Int4(10), OwnedDatum::Int8(8)],
        vec![OwnedDatum::Uint8(1), OwnedDatum::Int4(10), OwnedDatum::Null],
      ],
    },
  )?;
  assert_eq!(
    out,
    vec![vec![
      OwnedDatum::Int4(10),
      OwnedDatum::Int4(9),
      OwnedDatum::Int4(8),
      OwnedDatum::Int8(7),
      OwnedDatum::Int8(2),
    ]]
  );
  Ok(())
}

#[test]
fn streamed_partial_agg_enables_stream_final_agg_and_merges_region_boundary() -> TestResult {
  let mut plan = PlanIr::new();
  let scan = push_scan(&mut plan, 1)?;
  let key = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
  let g0 = plan.push_expr_ref(key)?;
  let a0 = push_agg_item(&mut plan, AggFunc::Count, None, false)?;
  let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: scan,
    group_li: g0..g0 + 1,
    agg_li: a0..a0 + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let plan = plan.with_root(agg);

  let mut table = hits_table();
  table.column_li = vec![ColumnMeta::new(ColId::new(1), "k", SqlType::Int8)];
  let split = PushdownPlan {
    req_type: REQ_TYPE_DAG,
    scan_plan_id: Some(scan),
    scan_table_id: Some(table.table_id),
    scan_route: ScanRoute::HotTiKv,
    scope_id: None,
    has_join: false,
    runtime_filter: None,
    out_field_li: Vec::new(),
    primary_col_id_li: vec![ColId::new(1)],
    exec_li: vec![
      TiKvExec::TableScan {
        desc: false,
        primary_col_id_li: vec![ColId::new(1)],
        scope_id: None,
      },
      TiKvExec::PartialAgg {
        group_by_li: vec![key],
        agg_li: vec![a0],
        streamed: true,
      },
    ],
    local_li: Vec::new(),
    range_li: Vec::new(),
    output_offset_li: vec![0, 1],
    paging_size: 0,
    read: ReadStrategy::default(),
  };
  let compiled = compile_dag_plan::<PgDialect>(&plan, &split, DagCompileCtx::new(&table))?;
  let layout = compiled.partial_agg.ok_or("expected PartialAggLayout")?;
  assert!(layout.streamed);

  // Ordered partial rows across 3 regions with duplicate keys on both boundaries.
  let rows = vec![
    vec![OwnedDatum::Uint8(2), OwnedDatum::Null],
    vec![OwnedDatum::Uint8(1), OwnedDatum::Null],
    vec![OwnedDatum::Uint8(3), OwnedDatum::Int8(1)],
    vec![OwnedDatum::Uint8(4), OwnedDatum::Int8(2)],
    vec![OwnedDatum::Uint8(5), OwnedDatum::Int8(2)],
    vec![OwnedDatum::Uint8(6), OwnedDatum::Int8(2)],
    vec![OwnedDatum::Uint8(7), OwnedDatum::Int8(3)],
  ];
  let leaf = Rc::new(RefCell::new(PartialLeaf {
    scan_id: scan,
    layout,
    rows,
  }));
  let mut exec = compile_rc::<PgDialect, NoSysView, _>(Rc::new(plan), leaf)?;
  match &exec {
    PhysExec::Aggregate(agg_exec) => assert!(agg_exec.is_streamed()),
    _ => return Err("expected final AggregateExec".into()),
  }
  let rt = MockRuntime::new()?;
  let mut ctx = ExecContext::new(TimeoutBudget::empty());
  let out = rt.block_on(async move {
    let mut out = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      out.extend(chunk.row_iter());
    }
    Ok::<_, Box<dyn error::Error>>(out)
  })?;
  assert_eq!(
    out,
    vec![
      vec![OwnedDatum::Null, OwnedDatum::Int8(3)],
      vec![OwnedDatum::Int8(1), OwnedDatum::Int8(3)],
      vec![OwnedDatum::Int8(2), OwnedDatum::Int8(15)],
      vec![OwnedDatum::Int8(3), OwnedDatum::Int8(7)],
    ]
  );
  Ok(())
}

#[test]
fn streamed_partial_agg_falls_back_to_hash_for_unsafe_or_distinct() -> TestResult {
  for (key_ty, streamed, distinct) in [
    (SqlType::Int8, false, false),
    (SqlType::Float8, true, false),
    (SqlType::Text, true, false),
    (SqlType::Int8, true, true),
  ] {
    let mut plan = PlanIr::new();
    let scan = push_scan(&mut plan, if distinct { 2 } else { 1 })?;
    let key = plan.push_expr(ExprNode::Column(0), ty(key_ty))?;
    let g0 = plan.push_expr_ref(key)?;
    let a0 = push_agg_item(&mut plan, AggFunc::Count, None, false)?;
    let agg_end = if distinct {
      let d_col = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8))?;
      let a1 = push_agg_item(&mut plan, AggFunc::Count, Some(d_col), true)?;
      a1 + 1
    } else {
      a0 + 1
    };
    let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
      input: scan,
      group_li: g0..g0 + 1,
      agg_li: a0..agg_end,
      having: None,
      grouping_set_li: Vec::new(),
    })))?;
    let plan = plan.with_root(agg);
    let layout = if distinct {
      PartialAggLayout {
        out_ty: vec![SqlType::Uint8, key_ty, SqlType::Int8],
        agg_state_li: vec![PartialStateCol {
          count: 0,
          sum: 0,
          variance: None,
        }],
        group_col_li: vec![1, 2],
        group_expr_li: Vec::new(),
        streamed,
      }
    } else {
      PartialAggLayout {
        out_ty: vec![SqlType::Uint8, key_ty],
        agg_state_li: vec![PartialStateCol {
          count: 0,
          sum: 0,
          variance: None,
        }],
        group_col_li: vec![1],
        group_expr_li: Vec::new(),
        streamed,
      }
    };
    let leaf = Rc::new(RefCell::new(PartialLeaf {
      scan_id: scan,
      layout,
      rows: Vec::new(),
    }));
    let exec = compile_rc::<PgDialect, NoSysView, _>(Rc::new(plan), leaf)?;
    match &exec {
      PhysExec::Aggregate(agg_exec) => {
        assert!(
          !agg_exec.is_streamed(),
          "expected HashAgg fallback for key_ty={key_ty:?} streamed={streamed} distinct={distinct}"
        );
      }
      _ => return Err("expected final AggregateExec".into()),
    }
  }
  Ok(())
}
