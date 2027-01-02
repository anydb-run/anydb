//! Fail-closed regression tests for optimizer metadata, IR bounds, and stats decoding.

use core::{error::Error as CoreError, num::NonZeroU32};

use anydb_base::{ColId, DatabaseId, IndexId, OrgId, RoleId, SchemaId, TableId, TierPolicy};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_USER_OID, IndexKind, IndexMeta,
  ReplicaIdentity, TableMeta,
};
use anydb_expr::{BinaryOp, ExprId, ExprIr, ExprNode, FuncId};
use anydb_index::{HnswKindConfig, VectorMetric, encode_expr, try_encode_hnsw_kind_raw};
use anydb_plan::{
  BoundValue, Error, ExprTy, NoStatsCatalog, PlanIr, PlanNode, ProjectItem, ScanNode, Slot,
  SortKey, StatsCatalog, StatsCatalogSpi, StmtKind, SystemColumn, TableSnapshot,
  opt::{
    AccessProbe, ColumnStat, IndexPredicate, IndexProbe, OptimizerPipeline, OrBranchProbe,
    PredClass, TableStat,
    index::{
      CoveringCheck, ExprProbe, IndexExprPredicate, build_covering_scan_plan, try_index_choice_li,
      try_index_expression_matches, try_pk_point_col_li, try_primary_key_col_li,
      try_select_access_path, try_select_index, try_select_index_merge_path,
      try_select_scan_access,
    },
    order::index_order_col_li,
    plan_hnsw_ann, prune_scan, select_scan_access,
  },
  stats::{
    AnalyzeColumnResp, Distribution, NDV_EXACT_LIMIT, NdvSketch, TableSample, try_encode_sample,
  },
};
use anydb_spi_type::SqlType;
use anydb_sql_ir::{NullOrder, SortDir};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};

type TestResult<T = ()> = Result<T, Box<dyn CoreError>>;

const fn ty(sql_type: SqlType) -> ExprTy {
  ExprTy {
    sql_type,
    nullable: false,
  }
}

fn expr(
  plan: &mut PlanIr,
  node: ExprNode,
  sql_type: SqlType,
) -> Result<ExprId, Box<dyn CoreError>> {
  Ok(plan.push_expr(node, ty(sql_type))?)
}

fn col_stat(ndv: u64, correlation: f64) -> ColumnStat {
  ColumnStat {
    kind: SqlType::Int8,
    numeric_prec: None,
    numeric_scale: None,
    ndv,
    null_frac: 0.0,
    histogram: None,
    byte_histogram: None,
    top_n: None,
    correlation,
    sketch: None,
  }
}

fn base_table_meta() -> Result<TableMeta, Box<dyn CoreError>> {
  let col_specs = [
    ("id", SqlType::Int8),
    ("a", SqlType::Int8),
    ("b", SqlType::Text),
    ("vec", SqlType::Vector),
  ];
  let column_li = col_specs
    .iter()
    .enumerate()
    .map(|(idx, (name, kind))| {
      let mut col = ColumnMeta::new(ColId::new((idx + 1) as u32), name, *kind);
      col.not_null = true;
      col
    })
    .collect();
  let pk_oid = NonZeroU32::new(FIRST_USER_OID + 100).ok_or("non-zero oid")?;
  Ok(TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name: LocalHipStr::from("t"),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 1,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li,
    constraint_li: vec![ConstraintMeta {
      name: LocalHipStr::from("t_pkey"),
      pg_oid: pk_oid,
      kind: ConstraintKind::PrimaryKey,
      conenforced: true,
      conperiod: false,
      convalidated: true,
      col_li: vec![ColId::new(1)],
      expr_raw: None,
    }],
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  })
}

fn plain_index(id: u64, name: &str, col_li: Vec<ColId>) -> IndexMeta {
  IndexMeta::new(
    IndexId::new(id),
    name,
    FIRST_USER_OID + 200 + id as u32,
    col_li,
  )
}

#[test]
fn corrupt_index_expr_and_pred_propagate_corrupt_index_meta() -> TestResult {
  let mut meta = base_table_meta()?;
  let mut bad_expr = plain_index(11, "bad_expr_idx", Vec::new());
  bad_expr.expr_raw = Some(vec![0xff, 0xfe, 0xfd]);
  meta.index_li = vec![bad_expr.clone()];

  let query_nodes = [
    ExprNode::Column(0),
    ExprNode::FuncCall {
      id: FuncId::Lower,
      arg_li: 0..1,
    },
  ];
  let query_args = [ExprId(0)];
  let expr_probe = ExprProbe {
    ir: ExprIr::new(&query_nodes, &query_args),
    root: ExprId(1),
    slot_col_li: &[ColId::new(3)],
    param_li: &[],
  };

  let err = try_index_expression_matches(&bad_expr, &meta, &expr_probe)
    .err()
    .ok_or("corrupt expr_raw must fail")?;
  assert!(matches!(
    err,
    Error::CorruptIndexMeta(ref info) if info.index.as_ref() == "bad_expr_idx"
  ));

  let expr_pred_li = [IndexExprPredicate {
    expr: expr_probe,
    class: PredClass::Eq,
  }];
  let probe = IndexProbe {
    expr_pred_li: &expr_pred_li,
    ..IndexProbe::default()
  };
  assert!(matches!(
    try_index_choice_li(&meta, &probe),
    Err(Error::CorruptIndexMeta(ref info)) if info.index.as_ref() == "bad_expr_idx"
  ));
  assert!(matches!(
    try_select_index(&meta, &probe),
    Err(Error::CorruptIndexMeta(ref info)) if info.index.as_ref() == "bad_expr_idx"
  ));
  assert!(matches!(
    try_select_scan_access(&meta, &probe),
    Err(Error::CorruptIndexMeta(ref info)) if info.index.as_ref() == "bad_expr_idx"
  ));
  let access_probe = AccessProbe {
    probe,
    table_row_cnt: 1_000.0,
    selectivity: 0.01,
    correlation: 0.0,
    row_width: 32.0,
  };
  assert!(matches!(
    try_select_access_path(&meta, &access_probe),
    Err(Error::CorruptIndexMeta(ref info)) if info.index.as_ref() == "bad_expr_idx"
  ));

  let mut bad_pred = plain_index(12, "bad_pred_idx", vec![ColId::new(2)]);
  bad_pred.pred_raw = Some(vec![0xff, 0xfe, 0xfd]);
  meta.index_li = vec![bad_pred];
  let pred_li = [IndexPredicate::eq(ColId::new(2))];
  let pred_probe = IndexProbe {
    pred_li: &pred_li,
    ..IndexProbe::default()
  };
  assert!(matches!(
    try_select_index(&meta, &pred_probe),
    Err(Error::CorruptIndexMeta(ref info)) if info.index.as_ref() == "bad_pred_idx"
  ));
  let b1 = [IndexPredicate::eq(ColId::new(2))];
  let b2 = [IndexPredicate::eq(ColId::new(1))];
  let branches = [
    OrBranchProbe {
      pred_li: &b1,
      selectivity: 0.001,
      correlation: 0.0,
    },
    OrBranchProbe {
      pred_li: &b2,
      selectivity: 0.001,
      correlation: 0.0,
    },
  ];
  assert!(matches!(
    try_select_index_merge_path(&meta, &branches, 100_000.0, 32.0),
    Err(Error::CorruptIndexMeta(ref info)) if info.index.as_ref() == "bad_pred_idx"
  ));

  let enc_nodes = [
    ExprNode::Column(3),
    ExprNode::FuncCall {
      id: FuncId::Lower,
      arg_li: 0..1,
    },
  ];
  let enc_args = [ExprId(0)];
  let mut good_expr = plain_index(13, "good_expr_idx", Vec::new());
  good_expr.expr_raw = Some(encode_expr(&enc_nodes, &enc_args, ExprId(1))?);
  meta.index_li = vec![good_expr];
  let selected = try_select_index(&meta, &probe)?.ok_or("expected valid expression index")?;
  assert_eq!(selected.index.index_id, IndexId::new(13));
  Ok(())
}

fn build_hnsw_plan(table_id: TableId) -> Result<PlanIr, Box<dyn CoreError>> {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let start = u32::try_from(plan.col_ref_li.len())?;
  plan.col_ref_li.extend([ColId::new(1), ColId::new(4)]);
  let end = u32::try_from(plan.col_ref_li.len())?;
  let scan = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id,
    schema_sig: 1,
    col_li: start..end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  let vec_col = expr(&mut plan, ExprNode::Column(1), SqlType::Vector)?;
  let query_lit = expr(&mut plan, ExprNode::Text("[1,2]"), SqlType::Text)?;
  let arg_start = u32::try_from(plan.expr_arg_li.len())?;
  plan.expr_arg_li.extend([vec_col, query_lit]);
  let arg_end = u32::try_from(plan.expr_arg_li.len())?;
  let dist = expr(
    &mut plan,
    ExprNode::FuncCall {
      id: FuncId::VecL2Distance,
      arg_li: arg_start..arg_end,
    },
    SqlType::Float8,
  )?;
  let proj_start = u32::try_from(plan.project_item_li.len())?;
  plan.project_item_li.push(ProjectItem {
    expr: dist,
    name_id: 0,
  });
  let proj_end = u32::try_from(plan.project_item_li.len())?;
  let project = plan.push_node(PlanNode::Project {
    input: scan,
    item_li: proj_start..proj_end,
  })?;
  let sort_col = expr(&mut plan, ExprNode::Column(0), SqlType::Float8)?;
  let sk_start = u32::try_from(plan.sort_key_li.len())?;
  plan.sort_key_li.push(SortKey {
    expr: sort_col,
    dir: SortDir::Asc,
    null_order: NullOrder::Last,
  });
  let sk_end = u32::try_from(plan.sort_key_li.len())?;
  let sort = plan.push_node(PlanNode::Sort {
    input: project,
    key_li: sk_start..sk_end,
  })?;
  let lim_expr = expr(&mut plan, ExprNode::Int8(5), SqlType::Int8)?;
  plan.root = plan.push_node(PlanNode::Limit {
    input: sort,
    limit: Some(lim_expr),
    offset: None,
    ties: None,
  })?;
  Ok(plan)
}

#[test]
fn corrupt_hnsw_kind_raw_propagates_corrupt_index_meta() -> TestResult {
  let mut meta = base_table_meta()?;
  let mut bad_hnsw = plain_index(21, "bad_hnsw_idx", vec![ColId::new(4)]);
  bad_hnsw.kind = IndexKind::Hnsw {
    raw: vec![0xff, 0x00, 0x01],
  };
  meta.index_li = vec![bad_hnsw];

  let mut catalog = HashMap::new();
  catalog.insert(meta.table_id, meta.clone());

  let mut plan = build_hnsw_plan(meta.table_id)?;
  let err = OptimizerPipeline::try_plan_hnsw_ann(&mut plan, &catalog)
    .err()
    .ok_or("corrupt HNSW raw must fail")?;
  assert!(matches!(
    err,
    Error::CorruptIndexMeta(ref info) if info.index.as_ref() == "bad_hnsw_idx"
  ));
  assert!(!plan_hnsw_ann(&mut plan, &catalog));

  let mut good_hnsw = plain_index(22, "good_hnsw_idx", vec![ColId::new(4)]);
  good_hnsw.kind = IndexKind::Hnsw {
    raw: try_encode_hnsw_kind_raw(HnswKindConfig::new(VectorMetric::L2, 16, 64), true)?,
  };
  meta.index_li = vec![good_hnsw];
  catalog.insert(meta.table_id, meta);
  assert!(OptimizerPipeline::try_plan_hnsw_ann(&mut plan, &catalog)?);
  Ok(())
}

#[test]
fn corrupt_pk_and_covering_missing_col_fail_closed() -> TestResult {
  let mut meta = base_table_meta()?;
  let idx = plain_index(31, "idx_a", vec![ColId::new(2)]);
  meta.index_li = vec![idx.clone()];
  meta.constraint_li[0].col_li = vec![ColId::new(999)];

  assert!(matches!(
    try_primary_key_col_li(&meta),
    Err(Error::Catalog(_))
  ));
  assert!(matches!(
    try_pk_point_col_li(&meta, &[IndexPredicate::eq(ColId::new(1))]),
    Err(Error::Catalog(_))
  ));
  assert!(matches!(
    try_select_scan_access(&meta, &IndexProbe::default()),
    Err(Error::Catalog(_))
  ));
  assert!(select_scan_access(&meta, &IndexProbe::default()).is_none());
  assert!(index_order_col_li(&meta, &idx).is_none());

  let valid_meta = base_table_meta()?;
  assert!(
    build_covering_scan_plan(&CoveringCheck {
      table: &valid_meta,
      index: &idx,
      projection_li: &[ColId::new(999), ColId::new(2)],
      used_slot_li: Some(&[1]),
      sys_col_li: &[],
      has_lock: false,
    })
    .is_none()
  );

  let mut dropped_meta = base_table_meta()?;
  dropped_meta.column_li[0].dropped = true;
  assert!(
    build_covering_scan_plan(&CoveringCheck {
      table: &dropped_meta,
      index: &idx,
      projection_li: &[ColId::new(1), ColId::new(2)],
      used_slot_li: Some(&[1]),
      sys_col_li: &[],
      has_lock: false,
    })
    .is_none()
  );
  Ok(())
}

#[test]
fn like_keyrange_and_index_merge_malformed_meta_fail_closed() -> TestResult {
  // Valid LIKE prefix still prunes cleanly through `try_like_column_range`:
  // a single trailing `%` yields an exact bound (`full == true`), whereas an
  // interior wildcard keeps the residual filter (`full == false`).
  let mut like_plan = PlanIr::new();
  let t_col = expr(&mut like_plan, ExprNode::Column(0), SqlType::Text)?;
  let t_pat = expr(&mut like_plan, ExprNode::Text("abc%"), SqlType::Text)?;
  let like_pred = expr(
    &mut like_plan,
    ExprNode::Binary {
      op: BinaryOp::Like,
      left: t_col,
      right: t_pat,
    },
    SqlType::Bool,
  )?;
  let pruned = prune_scan(&like_plan.as_ref(), Some(like_pred), 0)?;
  assert_eq!(pruned.range_li.len(), 1);
  assert!(pruned.full);

  let nec_pat = expr(&mut like_plan, ExprNode::Text("abc_%"), SqlType::Text)?;
  let nec_pred = expr(
    &mut like_plan,
    ExprNode::Binary {
      op: BinaryOp::Like,
      left: t_col,
      right: nec_pat,
    },
    SqlType::Bool,
  )?;
  let nec_pruned = prune_scan(&like_plan.as_ref(), Some(nec_pred), 0)?;
  assert_eq!(nec_pruned.range_li.len(), 1);
  assert!(!nec_pruned.full);

  let unprunable_pat = expr(&mut like_plan, ExprNode::Text("%abc"), SqlType::Text)?;
  let unprunable_pred = expr(
    &mut like_plan,
    ExprNode::Binary {
      op: BinaryOp::Like,
      left: t_col,
      right: unprunable_pat,
    },
    SqlType::Bool,
  )?;
  let unprunable = prune_scan(&like_plan.as_ref(), Some(unprunable_pred), 0)?;
  assert_eq!(unprunable.range_li.len(), 1);
  assert!(!unprunable.full);

  // Malformed PK descriptor must not fall through into CommonHandle branch building.
  let mut meta = base_table_meta()?;
  meta.index_li = vec![plain_index(41, "idx_a", vec![ColId::new(2)])];
  meta.constraint_li[0].col_li = vec![ColId::new(999)];

  let mut stats = StatsCatalog::new();
  stats.insert(
    meta.table_id,
    TableStat::new(100_000, vec![col_stat(100_000, 1.0), col_stat(1_000, 0.0)]),
  );

  let mut plan = PlanIr::new();
  let c_start = u32::try_from(plan.col_ref_li.len())?;
  plan.col_ref_li.extend([ColId::new(1), ColId::new(2)]);
  let c_end = u32::try_from(plan.col_ref_li.len())?;
  let c0 = expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?;
  let v0 = expr(&mut plan, ExprNode::Int8(5), SqlType::Int8)?;
  let eq0 = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: c0,
      right: v0,
    },
    SqlType::Bool,
  )?;
  let c1 = expr(&mut plan, ExprNode::Column(1), SqlType::Int8)?;
  let v1 = expr(&mut plan, ExprNode::Int8(7), SqlType::Int8)?;
  let eq1 = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: c1,
      right: v1,
    },
    SqlType::Bool,
  )?;
  let or_expr = expr(&mut plan, ExprNode::Or(eq0, eq1), SqlType::Bool)?;
  let scan_id = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: meta.table_id,
    schema_sig: 1,
    col_li: c_start..c_end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  plan.root = plan.push_node(PlanNode::Filter {
    input: scan_id,
    pred: or_expr,
  })?;

  let snap = TableSnapshot::from_meta(meta);
  assert!(!OptimizerPipeline::plan_index_merge(
    &mut plan, &snap, &stats
  ));
  assert!(plan.index_merge_of(scan_id).is_none());

  // Range on a secondary index whose column is missing/dropped must fail closed.
  let mut missing_col_meta = base_table_meta()?;
  missing_col_meta.column_li[1].dropped = true;
  missing_col_meta.index_li = vec![
    plain_index(42, "idx_a", vec![ColId::new(2)]),
    plain_index(43, "idx_b", vec![ColId::new(3)]),
  ];
  let mut r_plan = PlanIr::new();
  let rc_start = u32::try_from(r_plan.col_ref_li.len())?;
  r_plan.col_ref_li.extend([ColId::new(1), ColId::new(2)]);
  let rc_end = u32::try_from(r_plan.col_ref_li.len())?;
  let rc0 = expr(&mut r_plan, ExprNode::Column(0), SqlType::Int8)?;
  let rv0 = expr(&mut r_plan, ExprNode::Int8(5), SqlType::Int8)?;
  let r_eq = expr(
    &mut r_plan,
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: rc0,
      right: rv0,
    },
    SqlType::Bool,
  )?;
  let rc1 = expr(&mut r_plan, ExprNode::Column(1), SqlType::Int8)?;
  let rv1 = expr(&mut r_plan, ExprNode::Int8(10), SqlType::Int8)?;
  let r_gt = expr(
    &mut r_plan,
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: rc1,
      right: rv1,
    },
    SqlType::Bool,
  )?;
  let r_or = expr(&mut r_plan, ExprNode::Or(r_eq, r_gt), SqlType::Bool)?;
  let r_scan = r_plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: missing_col_meta.table_id,
    schema_sig: 1,
    col_li: rc_start..rc_end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  r_plan.root = r_plan.push_node(PlanNode::Filter {
    input: r_scan,
    pred: r_or,
  })?;
  let missing_snap = TableSnapshot::from_meta(missing_col_meta);
  assert!(!OptimizerPipeline::plan_index_merge(
    &mut r_plan,
    &missing_snap,
    &stats
  ));
  assert!(r_plan.index_merge_of(r_scan).is_none());
  Ok(())
}

#[test]
fn fold_corrupt_bound_value_fails_closed() -> TestResult {
  let mut plan = PlanIr::new();
  let bad_slot = plan.push_slot(Slot::Literal(BoundValue::Numeric("not_a_number".into())))?;
  let _bad_lit = expr(&mut plan, ExprNode::Param(bad_slot), SqlType::Numeric)?;
  let one = expr(&mut plan, ExprNode::Int8(1), SqlType::Int8)?;
  let two = expr(&mut plan, ExprNode::Int8(2), SqlType::Int8)?;
  let _add = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: one,
      right: two,
    },
    SqlType::Int8,
  )?;
  assert!(matches!(
    OptimizerPipeline::try_fold_constants(&mut plan),
    Err(Error::InvalidPlan("corrupt literal bound value"))
  ));
  assert!(!OptimizerPipeline::fold_constants(&mut plan));
  Ok(())
}

#[test]
fn predicate_pushdown_keeps_unmapped_slots_above_project() -> TestResult {
  let mut plan = PlanIr::new();
  let c_start = u32::try_from(plan.col_ref_li.len())?;
  plan.col_ref_li.extend([ColId::new(1), ColId::new(2)]);
  let c_end = u32::try_from(plan.col_ref_li.len())?;
  let scan = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 1,
    col_li: c_start..c_end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  let c0 = expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?;
  let one = expr(&mut plan, ExprNode::Int8(1), SqlType::Int8)?;
  let computed = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: c0,
      right: one,
    },
    SqlType::Int8,
  )?;
  let c1 = expr(&mut plan, ExprNode::Column(1), SqlType::Int8)?;
  let p_start = u32::try_from(plan.project_item_li.len())?;
  plan.project_item_li.extend([
    ProjectItem {
      expr: computed,
      name_id: 0,
    },
    ProjectItem {
      expr: c1,
      name_id: 1,
    },
  ]);
  let p_end = u32::try_from(plan.project_item_li.len())?;
  let project = plan.push_node(PlanNode::Project {
    input: scan,
    item_li: p_start..p_end,
  })?;

  let proj_col0 = expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?;
  let five = expr(&mut plan, ExprNode::Int8(5), SqlType::Int8)?;
  let gt5 = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: proj_col0,
      right: five,
    },
    SqlType::Bool,
  )?;
  let proj_col1 = expr(&mut plan, ExprNode::Column(1), SqlType::Int8)?;
  let seven = expr(&mut plan, ExprNode::Int8(7), SqlType::Int8)?;
  let eq7 = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: proj_col1,
      right: seven,
    },
    SqlType::Bool,
  )?;
  let pred = expr(&mut plan, ExprNode::And(gt5, eq7), SqlType::Bool)?;
  plan.root = plan.push_node(PlanNode::Filter {
    input: project,
    pred,
  })?;

  assert!(OptimizerPipeline::push_predicate_down(&mut plan));
  let Some(PlanNode::Filter {
    input: top_in,
    pred: remain,
  }) = plan.node(plan.root)
  else {
    return Err("expected remaining upper filter for computed slot 0".into());
  };
  assert!(matches!(
    plan.expr_ir().node(*remain),
    Some(ExprNode::Binary { .. })
  ));
  let Some(PlanNode::Project { input: pushed, .. }) = plan.node(*top_in) else {
    return Err("expected project below remaining filter".into());
  };
  assert!(matches!(plan.node(*pushed), Some(PlanNode::Filter { .. })));
  Ok(())
}

#[test]
fn cost_out_of_bounds_ir_range_and_stats_missing_col_fail_closed() -> TestResult {
  let mut plan = PlanIr::new();
  let scan = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 1,
    col_li: 10..12,
    key_slot: None,
    sys_col_li: vec![SystemColumn::Xmin],
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  plan.root = scan;
  assert!(matches!(
    OptimizerPipeline::try_estimate_cost(&plan.as_ref(), scan, &NoStatsCatalog, None),
    Err(Error::InvalidPlan("scan col_li out of bounds"))
  ));

  let mut sketch = NdvSketch::default();
  for i in 0..=(NDV_EXACT_LIMIT as u64 + 10) {
    sketch.try_insert(i.wrapping_mul(0x9e37_79b9_7f4a_7c15))?;
  }
  assert!(matches!(sketch, NdvSketch::Ultra(_)));

  let meta = base_table_meta()?;
  let raw = try_encode_sample(
    meta.phys_table_id,
    10,
    &[AnalyzeColumnResp {
      column_id: 99,
      row_cnt: 10,
      null_cnt: 0,
      ndv: 5,
      histogram: None,
      sketch: None,
      distribution: Distribution::None,
      mcv_li: Vec::new(),
    }],
  )?;
  let mut stats = StatsCatalog::new();
  let sample = TableSample::decode(&raw)?;
  assert!(matches!(
    stats.insert_sample(meta.table_id, Some(&meta), sample),
    Err(Error::InvalidPlan(
      "SYS_STATS column missing from table metadata"
    ))
  ));

  let mut dropped_meta = base_table_meta()?;
  dropped_meta.column_li[1].dropped = true;
  let dropped_raw = try_encode_sample(
    dropped_meta.phys_table_id,
    10,
    &[
      AnalyzeColumnResp {
        column_id: 1,
        row_cnt: 10,
        null_cnt: 0,
        ndv: 10,
        histogram: None,
        sketch: None,
        distribution: Distribution::None,
        mcv_li: Vec::new(),
      },
      AnalyzeColumnResp {
        column_id: 2,
        row_cnt: 10,
        null_cnt: 0,
        ndv: 5,
        histogram: None,
        sketch: None,
        distribution: Distribution::None,
        mcv_li: Vec::new(),
      },
    ],
  )?;
  stats.insert_sample(
    dropped_meta.table_id,
    Some(&dropped_meta),
    TableSample::decode(&dropped_raw)?,
  )?;
  assert!(
    stats
      .col_stat(dropped_meta.table_id, ColId::new(1))
      .is_some()
  );
  assert!(
    stats
      .col_stat(dropped_meta.table_id, ColId::new(2))
      .is_none()
  );
  Ok(())
}
