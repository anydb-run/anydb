#![recursion_limit = "256"]

//! r18p1 executor tests: `HashExists` `PartialAgg` (`Dedupe` / `MinMax`)
//! consumption, SQL 3VL / NULL semantics, multi-region merging, and safe fallback.

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{ColId, OwnedDatum, SqlType, TableId, TierPolicy, TimeoutBudget};
use anydb_exec::{
  DataRow, ExecContext, ExistsPartialAggLeaf, LeafBuilder, PartialAggLayout, PartialStateCol,
  PhysExec, ValuesExec, compile_rc,
};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{
  ExprTy, OuterRef, PlanId, PlanIr, PlanNode, PlanRef, ScanNode, Slot, SubqueryKind, SubqueryRef,
  opt::{ExistsPartialAggKind, ExistsPartialAggSpec},
};
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;
type PartialData = (Vec<SqlType>, Vec<DataRow>, PartialAggLayout);
type BuiltExistsPlan = Result<(PlanIr, PlanId, PlanId), Box<dyn error::Error>>;

fn ty(sql_type: SqlType) -> ExprTy {
  ExprTy {
    sql_type,
    nullable: true,
  }
}

fn run_phys(mut exec: PhysExec<ScopedMemKvStore>) -> Result<Vec<DataRow>, Box<dyn error::Error>> {
  let rt = MockRuntime::new()?;
  let mut ctx = ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
    .with_work_mem(1024 * 1024);
  rt.block_on(async move {
    let mut out = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      out.extend(chunk.row_iter());
    }
    Ok::<_, Box<dyn error::Error>>(out)
  })
}

struct ExistsPartialLeaf {
  outer_id: PlanId,
  inner_id: PlanId,
  outer_ty: Vec<SqlType>,
  outer_rows: Vec<DataRow>,
  inner_ty: Vec<SqlType>,
  inner_rows: Vec<DataRow>,
  partial_opt: Option<PartialData>,
  expected_kind: Option<ExistsPartialAggKind>,
  partial_called: bool,
  raw_inner_called: bool,
}

impl LeafBuilder<ScopedMemKvStore> for ExistsPartialLeaf {
  fn build_leaf(
    &mut self,
    _plan: &PlanRef<'_>,
    id: PlanId,
  ) -> anydb_exec::Result<Option<Box<PhysExec<ScopedMemKvStore>>>> {
    if id == self.outer_id {
      return Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
        self.outer_ty.clone(),
        self.outer_rows.clone(),
      )))));
    }
    if id == self.inner_id {
      self.raw_inner_called = true;
      return Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
        self.inner_ty.clone(),
        self.inner_rows.clone(),
      )))));
    }
    Ok(None)
  }

  fn build_exists_partial_agg_leaf(
    &mut self,
    _plan: &PlanRef<'_>,
    scan_id: PlanId,
    spec: &ExistsPartialAggSpec,
  ) -> anydb_exec::Result<Option<ExistsPartialAggLeaf<ScopedMemKvStore>>> {
    if scan_id != self.inner_id {
      return Ok(None);
    }
    if let Some(expected) = self.expected_kind {
      assert_eq!(spec.kind, expected);
    }
    self.partial_called = true;
    let Some((out_ty, rows, layout)) = self.partial_opt.clone() else {
      return Ok(None);
    };
    Ok(Some((
      Box::new(PhysExec::Values(ValuesExec::new(out_ty, rows))),
      layout,
    )))
  }
}

fn push_plain_scan(
  plan: &mut PlanIr,
  table_id: u32,
  col_id_li: &[u32],
) -> Result<PlanId, Box<dyn error::Error>> {
  let start = u32::try_from(plan.col_ref_li.len())?;
  for &cid in col_id_li {
    plan.col_ref_li.push(ColId::new(cid));
  }
  let end = u32::try_from(plan.col_ref_li.len())?;
  Ok(plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(u64::from(table_id)),
    schema_sig: 0,
    col_li: start..end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?)
}

fn push_outer_ref(
  plan: &mut PlanIr,
  col_slot: u32,
  sql_type: SqlType,
) -> Result<ExprId, Box<dyn error::Error>> {
  let slot_idx = u32::try_from(plan.slot_li.len())?;
  plan
    .slot_li
    .push(Slot::OuterRef(OuterRef { depth: 1, col_slot }));
  Ok(plan.push_expr(ExprNode::Param(slot_idx), ty(sql_type))?)
}

fn build_q4(negated: bool) -> BuiltExistsPlan {
  let mut plan = PlanIr::new();
  let outer = push_plain_scan(&mut plan, 1, &[1])?;
  let inner = push_plain_scan(&mut plan, 2, &[1])?;
  let l_key = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
  let o_key = push_outer_ref(&mut plan, 0, SqlType::Int8)?;
  let eq = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: l_key,
      right: o_key,
    },
    ty(SqlType::Bool),
  )?;
  let inner_filter = plan.push_node(PlanNode::Filter {
    input: inner,
    pred: eq,
  })?;
  let sub_slot = u32::try_from(plan.slot_li.len())?;
  plan.slot_li.push(Slot::Subquery(SubqueryRef {
    plan: inner_filter,
    kind: SubqueryKind::Exists,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }));
  let exists_expr = plan.push_expr(ExprNode::Param(sub_slot), ty(SqlType::Bool))?;
  let pred = if negated {
    plan.push_expr(ExprNode::Not(exists_expr), ty(SqlType::Bool))?
  } else {
    exists_expr
  };
  let outer_filter = plan.push_node(PlanNode::Filter { input: outer, pred })?;
  Ok((plan.with_root(outer_filter), outer, inner))
}

fn build_q21(key_ty: SqlType, val_ty: SqlType, negated: bool) -> BuiltExistsPlan {
  let mut plan = PlanIr::new();
  let outer = push_plain_scan(&mut plan, 1, &[1, 2])?;
  let inner = push_plain_scan(&mut plan, 2, &[1, 2])?;
  let l_key = plan.push_expr(ExprNode::Column(0), ty(key_ty))?;
  let o_key = push_outer_ref(&mut plan, 0, key_ty)?;
  let l_val = plan.push_expr(ExprNode::Column(1), ty(val_ty))?;
  let o_val = push_outer_ref(&mut plan, 1, val_ty)?;
  let eq = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: l_key,
      right: o_key,
    },
    ty(SqlType::Bool),
  )?;
  let ne = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Ne,
      left: l_val,
      right: o_val,
    },
    ty(SqlType::Bool),
  )?;
  let cond = plan.push_expr(ExprNode::And(eq, ne), ty(SqlType::Bool))?;
  let inner_filter = plan.push_node(PlanNode::Filter {
    input: inner,
    pred: cond,
  })?;
  let sub_slot = u32::try_from(plan.slot_li.len())?;
  plan.slot_li.push(Slot::Subquery(SubqueryRef {
    plan: inner_filter,
    kind: SubqueryKind::Exists,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }));
  let exists_expr = plan.push_expr(ExprNode::Param(sub_slot), ty(SqlType::Bool))?;
  let pred = if negated {
    plan.push_expr(ExprNode::Not(exists_expr), ty(SqlType::Bool))?
  } else {
    exists_expr
  };
  let outer_filter = plan.push_node(PlanNode::Filter { input: outer, pred })?;
  Ok((plan.with_root(outer_filter), outer, inner))
}

#[test]
fn exists_partial_dedupe_q4_int_fast_path_and_fallback() -> TestResult {
  let outer_rows = vec![
    vec![OwnedDatum::Int8(1)],
    vec![OwnedDatum::Int8(2)],
    vec![OwnedDatum::Int8(3)],
    vec![OwnedDatum::Null],
  ];
  let partial_layout = PartialAggLayout {
    out_ty: vec![SqlType::Int8],
    agg_state_li: Vec::new(),
    group_col_li: vec![0],
    group_expr_li: Vec::new(),
    streamed: false,
  };
  let partial_rows = vec![
    vec![OwnedDatum::Int8(1)],
    vec![OwnedDatum::Int8(1)], // Duplicate partial row from another region.
    vec![OwnedDatum::Int8(3)],
    vec![OwnedDatum::Null],
  ];

  // EXISTS with PartialAgg Dedupe.
  let (plan, outer, inner) = build_q4(false)?;
  let leaf = Rc::new(RefCell::new(ExistsPartialLeaf {
    outer_id: outer,
    inner_id: inner,
    outer_ty: vec![SqlType::Int8],
    outer_rows: outer_rows.clone(),
    inner_ty: vec![SqlType::Int8],
    inner_rows: Vec::new(),
    partial_opt: Some((
      vec![SqlType::Int8],
      partial_rows.clone(),
      partial_layout.clone(),
    )),
    expected_kind: Some(ExistsPartialAggKind::Dedupe),
    partial_called: false,
    raw_inner_called: false,
  }));
  let exec =
    compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), Rc::clone(&leaf))?;
  assert!(leaf.borrow().partial_called);
  let out = run_phys(exec)?;
  assert_eq!(
    out,
    vec![vec![OwnedDatum::Int8(1)], vec![OwnedDatum::Int8(3)]]
  );

  // NOT EXISTS complements EXISTS (and keeps NULL outer row).
  let (plan, outer, inner) = build_q4(true)?;
  let leaf = Rc::new(RefCell::new(ExistsPartialLeaf {
    outer_id: outer,
    inner_id: inner,
    outer_ty: vec![SqlType::Int8],
    outer_rows: outer_rows.clone(),
    inner_ty: vec![SqlType::Int8],
    inner_rows: Vec::new(),
    partial_opt: Some((vec![SqlType::Int8], partial_rows, partial_layout)),
    expected_kind: Some(ExistsPartialAggKind::Dedupe),
    partial_called: false,
    raw_inner_called: false,
  }));
  let exec =
    compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), Rc::clone(&leaf))?;
  let out = run_phys(exec)?;
  assert_eq!(out, vec![vec![OwnedDatum::Int8(2)], vec![OwnedDatum::Null]]);

  // Mismatched layout falls back to raw inner scan safely.
  let (plan, outer, inner) = build_q4(false)?;
  let bad_layout = PartialAggLayout {
    out_ty: vec![SqlType::Int8],
    agg_state_li: vec![PartialStateCol {
      count: 0,
      sum: 0,
      variance: None,
    }],
    group_col_li: vec![0],
    group_expr_li: Vec::new(),
    streamed: false,
  };
  let leaf = Rc::new(RefCell::new(ExistsPartialLeaf {
    outer_id: outer,
    inner_id: inner,
    outer_ty: vec![SqlType::Int8],
    outer_rows,
    inner_ty: vec![SqlType::Int8],
    inner_rows: vec![vec![OwnedDatum::Int8(2)]],
    partial_opt: Some((vec![SqlType::Int8], Vec::new(), bad_layout)),
    expected_kind: Some(ExistsPartialAggKind::Dedupe),
    partial_called: false,
    raw_inner_called: false,
  }));
  let exec =
    compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), Rc::clone(&leaf))?;
  assert!(leaf.borrow().partial_called);
  assert!(leaf.borrow().raw_inner_called);
  let out = run_phys(exec)?;
  assert_eq!(out, vec![vec![OwnedDatum::Int8(2)]]);
  Ok(())
}

#[test]
fn exists_partial_minmax_q21_preserves_sql_3vl_and_multi_region_merge() -> TestResult {
  // Int8 key + Int4 val exercises the compact r17p3 i64 path with MinMax PartialAgg.
  // Partial layout: [MIN(val), MAX(val), key].
  let layout = PartialAggLayout {
    out_ty: vec![SqlType::Int4, SqlType::Int4, SqlType::Int8],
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
    ],
    group_col_li: vec![2],
    group_expr_li: Vec::new(),
    streamed: false,
  };
  let partial_rows = vec![
    // Key 1: all inner_col NULL -> MIN=NULL, MAX=NULL -> never matches EXISTS.
    vec![OwnedDatum::Null, OwnedDatum::Null, OwnedDatum::Int8(1)],
    // Key 2: single non-null value 7.
    vec![
      OwnedDatum::Int4(7),
      OwnedDatum::Int4(7),
      OwnedDatum::Int8(2),
    ],
    // Key 3: two distinct values 2 and 9 -> matches every non-null outer_val.
    vec![
      OwnedDatum::Int4(2),
      OwnedDatum::Int4(9),
      OwnedDatum::Int8(3),
    ],
    // Key 4: merged from two regions with distinct singletons (5 and 8) -> Many.
    vec![
      OwnedDatum::Int4(5),
      OwnedDatum::Int4(5),
      OwnedDatum::Int8(4),
    ],
    vec![
      OwnedDatum::Int4(8),
      OwnedDatum::Int4(8),
      OwnedDatum::Int8(4),
    ],
    // Key 5: single non-null side (defensive half-null check).
    vec![OwnedDatum::Int4(3), OwnedDatum::Null, OwnedDatum::Int8(5)],
    // NULL inner key must be skipped.
    vec![OwnedDatum::Int4(1), OwnedDatum::Int4(2), OwnedDatum::Null],
  ];
  let outer_rows = vec![
    vec![OwnedDatum::Int8(1), OwnedDatum::Int4(7)],
    vec![OwnedDatum::Int8(2), OwnedDatum::Int4(7)],
    vec![OwnedDatum::Int8(2), OwnedDatum::Int4(9)],
    vec![OwnedDatum::Int8(2), OwnedDatum::Null],
    vec![OwnedDatum::Int8(3), OwnedDatum::Int4(2)],
    vec![OwnedDatum::Int8(3), OwnedDatum::Int4(9)],
    vec![OwnedDatum::Int8(3), OwnedDatum::Null],
    vec![OwnedDatum::Int8(4), OwnedDatum::Int4(5)],
    vec![OwnedDatum::Int8(4), OwnedDatum::Int4(8)],
    vec![OwnedDatum::Int8(5), OwnedDatum::Int4(3)],
    vec![OwnedDatum::Int8(5), OwnedDatum::Int4(4)],
    vec![OwnedDatum::Int8(6), OwnedDatum::Int4(1)],
    vec![OwnedDatum::Null, OwnedDatum::Int4(1)],
  ];

  let (plan, outer, inner) = build_q21(SqlType::Int8, SqlType::Int4, false)?;
  let leaf = Rc::new(RefCell::new(ExistsPartialLeaf {
    outer_id: outer,
    inner_id: inner,
    outer_ty: vec![SqlType::Int8, SqlType::Int4],
    outer_rows: outer_rows.clone(),
    inner_ty: vec![SqlType::Int8, SqlType::Int4],
    inner_rows: Vec::new(),
    partial_opt: Some((layout.out_ty.clone(), partial_rows.clone(), layout.clone())),
    expected_kind: Some(ExistsPartialAggKind::MinMax),
    partial_called: false,
    raw_inner_called: false,
  }));
  let exec =
    compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), Rc::clone(&leaf))?;
  assert!(leaf.borrow().partial_called);
  let out = run_phys(exec)?;
  assert_eq!(
    out,
    vec![
      vec![OwnedDatum::Int8(2), OwnedDatum::Int4(9)],
      vec![OwnedDatum::Int8(3), OwnedDatum::Int4(2)],
      vec![OwnedDatum::Int8(3), OwnedDatum::Int4(9)],
      vec![OwnedDatum::Int8(4), OwnedDatum::Int4(5)],
      vec![OwnedDatum::Int8(4), OwnedDatum::Int4(8)],
      vec![OwnedDatum::Int8(5), OwnedDatum::Int4(4)],
    ]
  );

  // NOT EXISTS must select the exact complement.
  let (plan, outer, inner) = build_q21(SqlType::Int8, SqlType::Int4, true)?;
  let leaf = Rc::new(RefCell::new(ExistsPartialLeaf {
    outer_id: outer,
    inner_id: inner,
    outer_ty: vec![SqlType::Int8, SqlType::Int4],
    outer_rows,
    inner_ty: vec![SqlType::Int8, SqlType::Int4],
    inner_rows: Vec::new(),
    partial_opt: Some((layout.out_ty.clone(), partial_rows, layout)),
    expected_kind: Some(ExistsPartialAggKind::MinMax),
    partial_called: false,
    raw_inner_called: false,
  }));
  let exec =
    compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), Rc::clone(&leaf))?;
  let out = run_phys(exec)?;
  assert_eq!(
    out,
    vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Int4(7)],
      vec![OwnedDatum::Int8(2), OwnedDatum::Int4(7)],
      vec![OwnedDatum::Int8(2), OwnedDatum::Null],
      vec![OwnedDatum::Int8(3), OwnedDatum::Null],
      vec![OwnedDatum::Int8(5), OwnedDatum::Int4(3)],
      vec![OwnedDatum::Int8(6), OwnedDatum::Int4(1)],
      vec![OwnedDatum::Null, OwnedDatum::Int4(1)],
    ]
  );

  // Generic byte-key path (Bytea key + Bytea val).
  let g_layout = PartialAggLayout {
    out_ty: vec![SqlType::Bytea, SqlType::Bytea, SqlType::Bytea],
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
    ],
    group_col_li: vec![2],
    group_expr_li: Vec::new(),
    streamed: false,
  };
  let (plan, outer, inner) = build_q21(SqlType::Bytea, SqlType::Bytea, false)?;
  let leaf = Rc::new(RefCell::new(ExistsPartialLeaf {
    outer_id: outer,
    inner_id: inner,
    outer_ty: vec![SqlType::Bytea, SqlType::Bytea],
    outer_rows: vec![
      vec![
        OwnedDatum::Bytea(b"k1".as_slice().into()),
        OwnedDatum::Bytea(b"a".as_slice().into()),
      ],
      vec![
        OwnedDatum::Bytea(b"k1".as_slice().into()),
        OwnedDatum::Bytea(b"b".as_slice().into()),
      ],
      vec![
        OwnedDatum::Bytea(b"k2".as_slice().into()),
        OwnedDatum::Bytea(b"a".as_slice().into()),
      ],
      vec![
        OwnedDatum::Bytea(b"k3".as_slice().into()),
        OwnedDatum::Bytea(b"a".as_slice().into()),
      ],
    ],
    inner_ty: vec![SqlType::Bytea, SqlType::Bytea],
    inner_rows: Vec::new(),
    partial_opt: Some((
      g_layout.out_ty.clone(),
      vec![
        vec![
          OwnedDatum::Bytea(b"a".as_slice().into()),
          OwnedDatum::Bytea(b"a".as_slice().into()),
          OwnedDatum::Bytea(b"k1".as_slice().into()),
        ],
        vec![
          OwnedDatum::Bytea(b"a".as_slice().into()),
          OwnedDatum::Bytea(b"z".as_slice().into()),
          OwnedDatum::Bytea(b"k2".as_slice().into()),
        ],
        vec![
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Bytea(b"k3".as_slice().into()),
        ],
      ],
      g_layout,
    )),
    expected_kind: Some(ExistsPartialAggKind::MinMax),
    partial_called: false,
    raw_inner_called: false,
  }));
  let exec =
    compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), Rc::clone(&leaf))?;
  let out = run_phys(exec)?;
  assert_eq!(
    out,
    vec![
      vec![
        OwnedDatum::Bytea(b"k1".as_slice().into()),
        OwnedDatum::Bytea(b"b".as_slice().into()),
      ],
      vec![
        OwnedDatum::Bytea(b"k2".as_slice().into()),
        OwnedDatum::Bytea(b"a".as_slice().into()),
      ],
    ]
  );
  Ok(())
}
