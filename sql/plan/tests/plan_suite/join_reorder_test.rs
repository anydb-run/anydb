//! Unit tests for `SYS_STATS` decoding, join-order optimization and semantic boundaries.

use std::{error, num::NonZeroU32};

use anydb_base::{
  ColId, DatabaseId, LockStrength, LockWait, OrgId, SchemaId, ScopeId, SqlType, TableId,
};
use anydb_catalog::{ColumnMeta, ConstraintKind, ConstraintMeta};
use anydb_expr::{BinaryOp, ExprNode};
use anydb_plan::{
  NoStatsCatalog, StatsCatalog, StatsCatalogSpi,
  ir::{
    AggFunc, AggItem, AggregateNode, ExprTy, JoinNode, LockSpec, OuterRef, PlanId, PlanIr,
    PlanNode, ProjectItem, ScanNode, Slot, SortKey, StmtKind, SubqueryKind, SubqueryRef, TableFunc,
    TableFuncNode, ViewScanNode,
  },
  opt::{DEFAULT_POINT_SELECTIVITY, DEFAULT_ROW_CNT, JoinKindPlan, OptimizerPipeline},
};
use anydb_sql_ir::{JoinKind, NullOrder, SortDir};

use crate::support::{SharedTableSpec, shared_table};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn view_scan_joins_become_hash_joins_after_reorder() -> TestResult {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let scan = push_scan(&mut plan, 10, 2)?;
  let view = plan.push_node(PlanNode::ViewScan(ViewScanNode {
    view_id: 7,
    col_len: 2,
    filter: None,
  }))?;
  let pred = eq_col(&mut plan, 0, 2)?;
  let join = plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Cross,
    left: scan,
    right: view,
    on: None,
  }))?;
  let filter = plan.push_node(PlanNode::Filter { input: join, pred })?;
  let col = plan.push_expr(ExprNode::Column(3), INT_TY)?;
  let name = plan.push_name("total_revenue")?;
  let item = plan.push_project_item(ProjectItem {
    expr: col,
    name_id: name,
  })?;
  let root = plan.push_node(PlanNode::Project {
    input: filter,
    item_li: item..item.saturating_add(1),
  })?;
  plan.root = root;

  let report = OptimizerPipeline::reorder_join(&mut plan, &NoStatsCatalog);
  assert!(report.changed, "view join must be reordered");
  let mut join_cnt = 0usize;
  let mut stack = vec![plan.root];
  let mut seen = Vec::new();
  while let Some(id) = stack.pop() {
    if seen.contains(&id) {
      continue;
    }
    seen.push(id);
    match plan.node(id) {
      Some(
        PlanNode::Project { input, .. }
        | PlanNode::Filter { input, .. }
        | PlanNode::Sort { input, .. },
      ) => stack.push(*input),
      Some(PlanNode::Join(join)) => {
        join_cnt += 1;
        assert_eq!(join.kind, JoinKind::Inner);
        assert!(join.on.is_some(), "join predicate must become an equi-join");
        stack.push(join.left);
        stack.push(join.right);
      }
      _ => {}
    }
  }
  assert_eq!(join_cnt, 1, "cross join must be replaced by one inner join");
  assert!(
    report
      .join_kind_li
      .values()
      .all(|kind| *kind == JoinKindPlan::HashJoin),
    "view equi-join must choose HashJoin"
  );
  Ok(())
}

#[test]
fn left_join_inner_condition_moves_to_inner_filter() -> TestResult {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let customer = push_scan(&mut plan, 10, 2)?;
  let orders = push_scan(&mut plan, 20, 2)?;
  let equi = eq_col(&mut plan, 0, 2)?;
  let inner_only = eq_int_const(&mut plan, 3, 0)?;
  let on = plan.push_expr(ExprNode::And(equi, inner_only), BOOL_TY)?;
  let root = join_node(&mut plan, JoinKind::Left, customer, orders, Some(on))?;
  plan.root = root;

  let report = OptimizerPipeline::reorder_join(&mut plan, &NoStatsCatalog);
  assert!(report.changed, "left join inner condition must move");
  let Some(PlanNode::Join(join)) = plan.node(plan.root).cloned() else {
    return Err("left join disappeared".into());
  };
  assert_eq!(join.kind, JoinKind::Left);
  assert!(
    matches!(plan.node(join.right), Some(PlanNode::Filter { .. })),
    "inner-only condition must filter the inner child"
  );
  let Some(on) = join.on else {
    return Err("equi join condition disappeared".into());
  };
  let Some(ExprNode::Binary {
    op: BinaryOp::Eq, ..
  }) = plan.expr_ir().node(on)
  else {
    return Err("join must keep only the equi conjunct".into());
  };
  Ok(())
}

const BOOL_TY: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};
const INT_TY: ExprTy = ExprTy {
  sql_type: SqlType::Int8,
  nullable: false,
};
const TEXT_TY: ExprTy = ExprTy {
  sql_type: SqlType::Text,
  nullable: false,
};

type ColStatSeed<'a> = (i64, u64, u64, u64, &'a [(&'a str, u64)]);

fn encode_pst0_table(phys_id: i64, row_cnt: u64, col_li: &[ColStatSeed<'_>]) -> Vec<u8> {
  let mut out = Vec::new();
  out.extend_from_slice(b"PST0");
  out.push(2);
  out.extend_from_slice(&phys_id.to_le_bytes());
  out.extend_from_slice(&row_cnt.to_le_bytes());
  out.extend_from_slice(&(col_li.len() as u32).to_le_bytes());
  for &(col_id, col_rows, null_cnt, ndv, mcv_li) in col_li {
    out.extend_from_slice(&col_id.to_le_bytes());
    out.extend_from_slice(&col_rows.to_le_bytes());
    out.extend_from_slice(&null_cnt.to_le_bytes());
    out.extend_from_slice(&ndv.to_le_bytes());
    out.push(0); // no histogram
    out.push(0); // no sketch
    out.extend_from_slice(&(mcv_li.len() as u32).to_le_bytes());
    for &(val, cnt) in mcv_li {
      out.extend_from_slice(&(val.len() as u32).to_le_bytes());
      out.extend_from_slice(val.as_bytes());
      out.extend_from_slice(&cnt.to_le_bytes());
    }
  }
  out
}

fn push_scan(
  plan: &mut PlanIr,
  table_id: u64,
  col_cnt: u32,
) -> Result<PlanId, Box<dyn error::Error>> {
  let start = u32::try_from(plan.col_ref_li.len())?;
  for idx in 1..=col_cnt {
    plan.push_col_ref(ColId::new(idx))?;
  }
  let end = u32::try_from(plan.col_ref_li.len())?;
  let id = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(table_id),
    schema_sig: 1,
    scope_id: None,
    col_li: start..end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: Default::default(),
    order_li: Vec::new(),
  })))?;
  Ok(id)
}

fn eq_col(
  plan: &mut PlanIr,
  left_slot: u32,
  right_slot: u32,
) -> Result<anydb_expr::ExprId, Box<dyn error::Error>> {
  let l = plan.push_expr(ExprNode::Column(left_slot), INT_TY)?;
  let r = plan.push_expr(ExprNode::Column(right_slot), INT_TY)?;
  Ok(plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: l,
      right: r,
    },
    BOOL_TY,
  )?)
}

fn eq_int_const(
  plan: &mut PlanIr,
  slot: u32,
  val: i64,
) -> Result<anydb_expr::ExprId, Box<dyn error::Error>> {
  let l = plan.push_expr(ExprNode::Column(slot), INT_TY)?;
  let r = plan.push_expr(ExprNode::Int8(val), INT_TY)?;
  Ok(plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: l,
      right: r,
    },
    BOOL_TY,
  )?)
}

fn eq_text_const(
  plan: &mut PlanIr,
  slot: u32,
  val: &'static str,
) -> Result<anydb_expr::ExprId, Box<dyn error::Error>> {
  let l = plan.push_expr(ExprNode::Column(slot), TEXT_TY)?;
  let r = plan.push_expr(ExprNode::Text(val), TEXT_TY)?;
  Ok(plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: l,
      right: r,
    },
    BOOL_TY,
  )?)
}

fn join_node(
  plan: &mut PlanIr,
  kind: JoinKind,
  left: PlanId,
  right: PlanId,
  on: Option<anydb_expr::ExprId>,
) -> Result<PlanId, Box<dyn error::Error>> {
  Ok(plan.push_node(PlanNode::Join(JoinNode {
    kind,
    left,
    right,
    on,
  }))?)
}

fn push_proj(
  plan: &mut PlanIr,
  input: PlanId,
  col_li: &[(u32, &str)],
) -> Result<PlanId, Box<dyn error::Error>> {
  let start = plan.mark_project_item();
  for &(slot, name) in col_li {
    let expr = plan.push_expr(ExprNode::Column(slot), INT_TY)?;
    let name_id = plan.push_name(name)?;
    plan.push_project_item(ProjectItem { expr, name_id })?;
  }
  let item_li = plan.project_range_tail(start)?;
  Ok(plan.push_node(PlanNode::Project { input, item_li })?)
}

fn and_all(
  plan: &mut PlanIr,
  li: &[anydb_expr::ExprId],
) -> Result<anydb_expr::ExprId, Box<dyn error::Error>> {
  let mut acc = li[0];
  for &next in &li[1..] {
    acc = plan.push_expr(ExprNode::And(acc, next), BOOL_TY)?;
  }
  Ok(acc)
}

fn count_cross_joins(plan: &PlanIr, root: PlanId) -> usize {
  let mut total = 0usize;
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    match plan.node(id) {
      Some(PlanNode::Join(join)) => {
        if join.kind == JoinKind::Cross && join.on.is_none() {
          total += 1;
        }
        stack.push(join.left);
        stack.push(join.right);
      }
      Some(
        PlanNode::Filter { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Lateral { input, .. },
      ) => stack.push(*input),
      Some(PlanNode::Aggregate(agg)) => stack.push(agg.input),
      _ => {}
    }
  }
  total
}

fn leaf_order_table_ids(plan: &PlanIr, root: PlanId) -> Vec<u64> {
  let mut out = Vec::new();
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    match plan.node(id) {
      Some(PlanNode::Scan(s)) => out.push(s.table_id.get()),
      Some(PlanNode::Join(j)) => {
        stack.push(j.right);
        stack.push(j.left);
      }
      Some(
        PlanNode::Filter { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Lateral { input, .. },
      ) => stack.push(*input),
      Some(PlanNode::Aggregate(agg)) => stack.push(agg.input),
      _ => {}
    }
  }
  out
}

fn resolve_col_provenance(plan: &PlanIr, id: PlanId, slot: u32) -> Option<(u64, u32)> {
  let mut cur = id;
  let mut cur_slot = slot as usize;
  loop {
    match plan.node(cur)? {
      PlanNode::Scan(s) => {
        let cid = plan.col_ref_li.get(s.col_li.start as usize + cur_slot)?;
        return Some((s.table_id.get(), cid.get()));
      }
      PlanNode::Filter { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Lateral { input, .. } => cur = *input,
      PlanNode::Join(j) => {
        let lw = subtree_width(plan, j.left)?;
        if cur_slot < lw {
          cur = j.left;
        } else {
          cur = j.right;
          cur_slot -= lw;
        }
      }
      _ => return None,
    }
  }
}

fn subtree_width(plan: &PlanIr, id: PlanId) -> Option<usize> {
  match plan.node(id)? {
    PlanNode::Scan(s) => Some((s.col_li.end - s.col_li.start) as usize + s.sys_col_li.len()),
    PlanNode::Filter { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Lateral { input, .. } => subtree_width(plan, *input),
    PlanNode::Project { item_li, .. } => Some((item_li.end - item_li.start) as usize),
    PlanNode::TableFunc(tf) => Some(tf.col_len as usize),
    PlanNode::Join(j) => Some(subtree_width(plan, j.left)? + subtree_width(plan, j.right)?),
    _ => None,
  }
}

#[test]
fn sys_stats_decode_handles_dropped_columns_partial_analyze_and_corrupt_payload() -> TestResult {
  let mut meta = shared_table(SharedTableSpec {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(42),
    name: "item",
    scope_id: ScopeId::new(1),
    phys_table_id: 1001,
    col_li: &[("id", SqlType::Int8)],
  })
  .meta;
  let mut dropped = ColumnMeta::new(ColId::new(2), "old_col", SqlType::Int4);
  dropped.dropped = true;
  meta.column_li = vec![
    ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
    dropped,
    ColumnMeta::new(ColId::new(3), "region", SqlType::Text),
  ];
  meta.constraint_li = vec![ConstraintMeta {
    name: "pk".into(),
    pg_oid: NonZeroU32::new(1).ok_or("nz")?,
    kind: ConstraintKind::PrimaryKey,
    conenforced: true,
    conperiod: false,
    convalidated: true,
    col_li: vec![ColId::new(1)],
    expr_raw: None,
  }];

  let table_raw = encode_pst0_table(1001, 5_000, &[(1, 5_000, 0, 5_000, &[])]);
  let col3_raw = encode_pst0_table(1001, 5_000, &[(3, 5_000, 250, 5, &[("EUROPE", 1_000)])]);

  let mut catalog = StatsCatalog::new();
  assert!(catalog.decode_sys_stats(TableId::new(42), Some(&meta), &[&table_raw, &col3_raw],)?);

  assert_eq!(catalog.table_row_cnt(TableId::new(42)), 5_000.0);
  let col1 = catalog
    .col_stat(TableId::new(42), ColId::new(1))
    .ok_or("missing col 1")?;
  assert_eq!(col1.ndv, 5_000);
  assert_eq!(col1.correlation, 1.0);

  let col3 = catalog
    .col_stat(TableId::new(42), ColId::new(3))
    .ok_or("missing col 3 despite col 2 gap")?;
  assert_eq!(col3.ndv, 5);
  assert!((col3.null_frac - 0.05).abs() < 1e-9);
  assert!(col3.top_n.is_some());

  // Corrupt payload fails cleanly without panicking; empty catalog falls back.
  assert!(
    catalog
      .decode_sys_stats(TableId::new(99), None, &[b"BAD!"])
      .is_err()
  );
  assert_eq!(
    NoStatsCatalog.table_row_cnt(TableId::new(42)),
    DEFAULT_ROW_CNT
  );
  assert_eq!(
    NoStatsCatalog.point_selectivity(TableId::new(42), 0, 1.0),
    DEFAULT_POINT_SELECTIVITY
  );
  Ok(())
}

#[test]
fn tpch_q2_5_way_cross_join_and_correlated_subquery_eliminate_cross_products() -> TestResult {
  // Tables:
  // 1: part     (cols: p_partkey, p_size, p_mfgr)               offset 0..3
  // 2: supplier (cols: s_suppkey, s_nationkey, s_acctbal)       offset 3..6
  // 3: partsupp (cols: ps_partkey, ps_suppkey, ps_supplycost)   offset 6..9
  // 4: nation   (cols: n_nationkey, n_regionkey, n_name)        offset 9..12
  // 5: region   (cols: r_regionkey, r_name)                     offset 12..14
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;

  // Inner correlated subquery: SELECT min(ps_supplycost) FROM partsupp, supplier, nation, region
  // WHERE OuterRef(p_partkey) = ps_partkey AND s_suppkey = ps_suppkey AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey AND r_name = 'EUROPE'
  let sub_ps = push_scan(&mut plan, 3, 3)?; // 0..3
  let sub_s = push_scan(&mut plan, 2, 3)?; // 3..6
  let sub_n = push_scan(&mut plan, 4, 3)?; // 6..9
  let sub_r = push_scan(&mut plan, 5, 2)?; // 9..11
  let sub_j1 = join_node(&mut plan, JoinKind::Cross, sub_ps, sub_s, None)?;
  let sub_j2 = join_node(&mut plan, JoinKind::Cross, sub_j1, sub_n, None)?;
  let sub_j3 = join_node(&mut plan, JoinKind::Cross, sub_j2, sub_r, None)?;
  let outer_slot = plan.push_slot(Slot::OuterRef(OuterRef {
    depth: 1,
    col_slot: 0, // p_partkey in outer plan
  }))?;
  let outer_ref_expr = plan.push_expr(ExprNode::Param(outer_slot), INT_TY)?;
  let sub_ps_partkey = plan.push_expr(ExprNode::Column(0), INT_TY)?;
  let sub_p_eq = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: outer_ref_expr,
      right: sub_ps_partkey,
    },
    BOOL_TY,
  )?;
  let sub_e1 = eq_col(&mut plan, 3, 1)?; // s_suppkey = ps_suppkey
  let sub_e2 = eq_col(&mut plan, 4, 6)?; // s_nationkey = n_nationkey
  let sub_e3 = eq_col(&mut plan, 7, 9)?; // n_regionkey = r_regionkey
  let sub_rname = eq_text_const(&mut plan, 10, "EUROPE")?;
  let sub_pred = and_all(&mut plan, &[sub_p_eq, sub_e1, sub_e2, sub_e3, sub_rname])?;
  let sub_filter = plan.push_node(PlanNode::Filter {
    input: sub_j3,
    pred: sub_pred,
  })?;
  let sub_agg_arg = plan.push_expr(ExprNode::Column(2), INT_TY)?; // ps_supplycost
  let agg_item_idx = plan.push_agg_item(AggItem {
    func: AggFunc::Min,
    arg: Some(sub_agg_arg),
    distinct: false,
    order_li: 0..0,
    within_group_dir: None,
    delim: None,
    filter: None,
  })?;
  let agg_ref_start = plan.mark_agg_ref();
  plan.push_agg_ref(agg_item_idx)?;
  let agg_li = plan.agg_range_tail(agg_ref_start)?;
  let sub_agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: sub_filter,
    group_li: 0..0,
    agg_li,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let agg_slot = plan.push_slot(Slot::Aggregate(0))?;
  let agg_expr = plan.push_expr(ExprNode::Param(agg_slot), INT_TY)?;
  let name_id = plan.push_name("min")?;
  let p_start = plan.mark_project_item();
  plan.push_project_item(ProjectItem {
    expr: agg_expr,
    name_id,
  })?;
  let item_li = plan.project_range_tail(p_start)?;
  let sub_proj = plan.push_node(PlanNode::Project {
    input: sub_agg,
    item_li,
  })?;

  // Outer 5-table cross join
  let part = push_scan(&mut plan, 1, 3)?; // 0..3
  let supp = push_scan(&mut plan, 2, 3)?; // 3..6
  let ps = push_scan(&mut plan, 3, 3)?; // 6..9
  let nat = push_scan(&mut plan, 4, 3)?; // 9..12
  let reg = push_scan(&mut plan, 5, 2)?; // 12..14

  let j1 = join_node(&mut plan, JoinKind::Cross, part, supp, None)?;
  let j2 = join_node(&mut plan, JoinKind::Cross, j1, ps, None)?;
  let j3 = join_node(&mut plan, JoinKind::Cross, j2, nat, None)?;
  let j4 = join_node(&mut plan, JoinKind::Cross, j3, reg, None)?;

  let e_pp = eq_col(&mut plan, 0, 6)?; // p_partkey = ps_partkey
  let e_sp = eq_col(&mut plan, 3, 7)?; // s_suppkey = ps_suppkey
  let e_sn = eq_col(&mut plan, 4, 9)?; // s_nationkey = n_nationkey
  let e_nr = eq_col(&mut plan, 10, 12)?; // n_regionkey = r_regionkey
  let f_size = eq_int_const(&mut plan, 1, 15)?; // p_size = 15
  let f_reg = eq_text_const(&mut plan, 13, "EUROPE")?; // r_name = 'EUROPE'
  let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: sub_proj,
    kind: SubqueryKind::Scalar,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }))?;
  let sub_expr = plan.push_expr(ExprNode::Param(sub_slot), INT_TY)?;
  let ps_cost = plan.push_expr(ExprNode::Column(8), INT_TY)?;
  let e_sub = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ps_cost,
      right: sub_expr,
    },
    BOOL_TY,
  )?;

  let where_pred = and_all(&mut plan, &[e_pp, e_sp, e_sn, e_nr, f_size, f_reg, e_sub])?;
  let filter = plan.push_node(PlanNode::Filter {
    input: j4,
    pred: where_pred,
  })?;

  let proj = push_proj(
    &mut plan,
    filter,
    &[
      (5, "s_acctbal"),
      (11, "n_name"),
      (0, "p_partkey"),
      (13, "r_name"),
    ],
  )?;
  let sort_col = plan.push_expr(ExprNode::Column(0), INT_TY)?;
  let sk_start = plan.mark_sort_key();
  plan.push_sort_key(SortKey {
    expr: sort_col,
    dir: SortDir::Desc,
    null_order: NullOrder::Default,
  })?;
  let sk_li = plan.sort_range_tail(sk_start)?;
  let sort = plan.push_node(PlanNode::Sort {
    input: proj,
    key_li: sk_li,
  })?;
  plan.root = sort;
  plan.push_lock(LockSpec {
    plan: part,
    strength: LockStrength::Share,
    wait: LockWait::Block,
  });

  let mut stats = StatsCatalog::new();
  stats.decode_sys_stats(
    TableId::new(1),
    None,
    &[&encode_pst0_table(
      101,
      200_000,
      &[(1, 200_000, 0, 200_000, &[]), (2, 200_000, 0, 50, &[])],
    )],
  )?;
  stats.decode_sys_stats(
    TableId::new(2),
    None,
    &[&encode_pst0_table(
      102,
      10_000,
      &[(1, 10_000, 0, 10_000, &[]), (2, 10_000, 0, 25, &[])],
    )],
  )?;
  stats.decode_sys_stats(
    TableId::new(3),
    None,
    &[&encode_pst0_table(
      103,
      800_000,
      &[(1, 800_000, 0, 200_000, &[]), (2, 800_000, 0, 10_000, &[])],
    )],
  )?;
  stats.decode_sys_stats(
    TableId::new(4),
    None,
    &[&encode_pst0_table(
      104,
      25,
      &[(1, 25, 0, 25, &[]), (2, 25, 0, 5, &[])],
    )],
  )?;
  stats.decode_sys_stats(
    TableId::new(5),
    None,
    &[&encode_pst0_table(
      105,
      5,
      &[(1, 5, 0, 5, &[]), (2, 5, 0, 5, &[("EUROPE", 1)])],
    )],
  )?;

  let report = OptimizerPipeline::reorder_join(&mut plan, &stats);
  assert!(report.changed, "5-way join must be reordered");
  assert_eq!(
    count_cross_joins(&plan, plan.root),
    0,
    "outer 5-way join must eliminate all bare cross joins"
  );
  assert!(
    report
      .join_kind_li
      .values()
      .all(|kind| *kind == JoinKindPlan::HashJoin),
    "all connected equi-joins must choose HashJoin"
  );

  // Verify projected columns still resolve to the exact original `(table_id, col_id)`.
  let PlanNode::Sort { input: proj_id, .. } = plan.node(plan.root).ok_or("missing sort")? else {
    return Err("expected sort".into());
  };
  let PlanNode::Project {
    input: outer_filter_id,
    item_li,
  } = plan.node(*proj_id).cloned().ok_or("missing proj")?
  else {
    return Err("expected project".into());
  };
  let items = &plan.project_item_li[item_li.start as usize..item_li.end as usize];
  let expected_prov = [(2, 3), (4, 3), (1, 1), (5, 2)];
  for (item, expected) in items.iter().zip(expected_prov) {
    let Some(ExprNode::Column(slot)) = plan.expr_ir().node(item.expr) else {
      return Err("expected column projection".into());
    };
    assert_eq!(
      resolve_col_provenance(&plan, outer_filter_id, *slot),
      Some(expected),
      "projection slot must preserve provenance after reorder"
    );
  }

  // Verify the correlated subquery's `OuterRef` points to `part.p_partkey` (1, 1)
  // and its inner 4-table join also eliminated cross joins.
  let PlanNode::Filter {
    input: join_root_id,
    pred: remapped_sub_pred,
  } = plan
    .node(outer_filter_id)
    .cloned()
    .ok_or("missing filter")?
  else {
    return Err("expected residual subquery filter".into());
  };
  let expr_ir = plan.expr_ir();
  let Some(ExprNode::Binary {
    left: remapped_ps_cost,
    right: remapped_sub_expr,
    ..
  }) = expr_ir.node(remapped_sub_pred).cloned()
  else {
    return Err("expected binary eq".into());
  };
  let Some(ExprNode::Column(ps_cost_slot)) = expr_ir.node(remapped_ps_cost) else {
    return Err("expected ps_supplycost column".into());
  };
  assert_eq!(
    resolve_col_provenance(&plan, join_root_id, *ps_cost_slot),
    Some((3, 3))
  );
  let Some(ExprNode::Param(new_sub_slot)) = expr_ir.node(remapped_sub_expr) else {
    return Err("expected subquery param".into());
  };
  let Some(Slot::Subquery(sub_ref)) = plan.slot_li.get(*new_sub_slot as usize) else {
    return Err("expected subquery slot".into());
  };
  assert_eq!(
    count_cross_joins(&plan, sub_ref.plan),
    0,
    "correlated subquery join must also eliminate cross joins"
  );
  let remapped_outer_col = plan
    .slot_li
    .iter()
    .rev()
    .find_map(|s| match s {
      Slot::OuterRef(outer) if outer.depth == 1 => Some(outer.col_slot),
      _ => None,
    })
    .ok_or("missing outer ref")?;
  assert_eq!(
    resolve_col_provenance(&plan, join_root_id, remapped_outer_col),
    Some((1, 1)),
    "OuterRef inside subquery must remap to part.p_partkey"
  );

  let cost_map = OptimizerPipeline::estimate_cost(
    &plan.as_ref(),
    plan.root,
    &stats,
    Some(&report.join_kind_li),
  );
  let join_rows = cost_map
    .get(&join_root_id)
    .map(|c| c.row_cnt)
    .ok_or("missing join cost")?;
  assert!(
    join_rows < 5_000.0,
    "estimated Q2 join rows must drop far below cross product, got {join_rows}"
  );
  Ok(())
}

#[test]
fn outer_join_and_lateral_boundaries_block_cross_boundary_reordering() -> TestResult {
  // Plan: (t1 INNER t2) LEFT JOIN (t3 INNER t4)
  // With stats: t1=1000, t2=10, t3=2000, t4=5
  // Inside left child: t1 and t2 can swap; inside right child: t3 and t4 can swap.
  // Across LEFT JOIN: {t1, t2} stay strictly left and {t3, t4} stay strictly right.
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let t1 = push_scan(&mut plan, 1, 2)?; // 0..2
  let t2 = push_scan(&mut plan, 2, 2)?; // 2..4
  let t3 = push_scan(&mut plan, 3, 2)?; // 4..6
  let t4 = push_scan(&mut plan, 4, 2)?; // 6..8

  let on_12 = eq_col(&mut plan, 0, 2)?;
  let j_left = join_node(&mut plan, JoinKind::Inner, t1, t2, Some(on_12))?;
  let on_34 = eq_col(&mut plan, 0, 2)?;
  let j_right = join_node(&mut plan, JoinKind::Inner, t3, t4, Some(on_34))?;
  let on_outer = eq_col(&mut plan, 1, 5)?; // t1.col2 = t3.col2
  let left_join = join_node(&mut plan, JoinKind::Left, j_left, j_right, Some(on_outer))?;
  let proj = push_proj(
    &mut plan,
    left_join,
    &[(1, "c1"), (3, "c2"), (5, "c3"), (7, "c4")],
  )?;
  plan.root = proj;

  let mut stats = StatsCatalog::new();
  stats.decode_sys_stats(
    TableId::new(1),
    None,
    &[&encode_pst0_table(1, 10, &[(1, 10, 0, 10, &[])])],
  )?;
  stats.decode_sys_stats(
    TableId::new(2),
    None,
    &[&encode_pst0_table(2, 1_000, &[(1, 1_000, 0, 1_000, &[])])],
  )?;
  stats.decode_sys_stats(
    TableId::new(3),
    None,
    &[&encode_pst0_table(3, 5, &[(1, 5, 0, 5, &[])])],
  )?;
  stats.decode_sys_stats(
    TableId::new(4),
    None,
    &[&encode_pst0_table(4, 2_000, &[(1, 2_000, 0, 2_000, &[])])],
  )?;

  let _ = OptimizerPipeline::reorder_join(&mut plan, &stats);
  let PlanNode::Project {
    input: lj_id,
    item_li,
  } = plan.node(plan.root).cloned().ok_or("proj")?
  else {
    return Err("expected project".into());
  };
  let PlanNode::Join(lj) = plan.node(lj_id).cloned().ok_or("left join")? else {
    return Err("expected join".into());
  };
  assert_eq!(lj.kind, JoinKind::Left);
  assert_eq!(leaf_order_table_ids(&plan, lj.left), vec![2, 1]);
  assert_eq!(leaf_order_table_ids(&plan, lj.right), vec![4, 3]);

  // Verify LEFT JOIN ON predicate and Project items still point to exact provenance.
  let on_id = lj.on.ok_or("missing left join on")?;
  let Some(ExprNode::Binary { left, right, .. }) = plan.expr_ir().node(on_id).cloned() else {
    return Err("expected binary".into());
  };
  let Some(ExprNode::Column(ls)) = plan.expr_ir().node(left) else {
    return Err("expected left col".into());
  };
  let Some(ExprNode::Column(rs)) = plan.expr_ir().node(right) else {
    return Err("expected right col".into());
  };
  assert_eq!(resolve_col_provenance(&plan, lj_id, *ls), Some((1, 2)));
  assert_eq!(resolve_col_provenance(&plan, lj_id, *rs), Some((3, 2)));

  let items = &plan.project_item_li[item_li.start as usize..item_li.end as usize];
  for (item, expected) in items.iter().zip([(1, 2), (2, 2), (3, 2), (4, 2)]) {
    let Some(ExprNode::Column(slot)) = plan.expr_ir().node(item.expr) else {
      return Err("expected col".into());
    };
    assert_eq!(resolve_col_provenance(&plan, lj_id, *slot), Some(expected));
  }

  // Test LATERAL boundary: (t1=1000 CROSS t2=10) CROSS LATERAL (TableFunc(OuterRef(t1.col2)))
  let mut lat_plan = PlanIr::new();
  lat_plan.stmt_kind = StmtKind::Select;
  let lt1 = push_scan(&mut lat_plan, 1, 2)?; // 0..2
  let lt2 = push_scan(&mut lat_plan, 2, 2)?; // 2..4
  let lj_inner = join_node(&mut lat_plan, JoinKind::Cross, lt1, lt2, None)?;
  let eq_12 = eq_col(&mut lat_plan, 0, 2)?;
  let l_filter = lat_plan.push_node(PlanNode::Filter {
    input: lj_inner,
    pred: eq_12,
  })?;
  let o_slot = lat_plan.push_slot(Slot::OuterRef(OuterRef {
    depth: 1,
    col_slot: 1, // t1.col2
  }))?;
  let o_expr = lat_plan.push_expr(ExprNode::Param(o_slot), INT_TY)?;
  let arg_start = lat_plan.mark_expr_ref();
  lat_plan.push_expr_ref(o_expr)?;
  let arg_li = lat_plan.range_tail(arg_start)?;
  let tf = lat_plan.push_node(PlanNode::TableFunc(Box::new(TableFuncNode {
    func: TableFunc::Unnest,
    ext_func_name: None,
    arg_li,
    ordinality: false,
    col_len: 1,
    col_def_li: Vec::new(),
  })))?;
  let lateral = lat_plan.push_node(PlanNode::Lateral {
    input: tf,
    depth: 1,
  })?;
  let top_join = join_node(&mut lat_plan, JoinKind::Cross, l_filter, lateral, None)?;
  let lp = push_proj(&mut lat_plan, top_join, &[(1, "t1_c2"), (4, "tf_out")])?;
  lat_plan.root = lp;

  let _ = OptimizerPipeline::reorder_join(&mut lat_plan, &stats);
  let PlanNode::Project {
    input: top_j_id,
    item_li: lp_li,
  } = lat_plan.node(lat_plan.root).cloned().ok_or("lat proj")?
  else {
    return Err("expected project".into());
  };
  let PlanNode::Join(tj) = lat_plan.node(top_j_id).cloned().ok_or("lat join")? else {
    return Err("expected join".into());
  };
  assert!(
    matches!(lat_plan.node(tj.right), Some(PlanNode::Lateral { .. })),
    "LATERAL must remain on the right of the barrier join"
  );
  assert_eq!(
    leaf_order_table_ids(&lat_plan, tj.left),
    vec![2, 1],
    "t1 and t2 must swap so t1 moves to right (build) side"
  );
  // Left child swapped t1 (build, 10) and t2 (probe, 1000), so t1 is at 2..4
  // and OuterRef in TableFunc must still match t1.col2's new slot (3)!
  let PlanNode::Lateral { input: tf_id, .. } = lat_plan.node(tj.right).cloned().ok_or("lat")?
  else {
    return Err("expected lateral".into());
  };
  let PlanNode::TableFunc(tf_node) = lat_plan.node(tf_id).cloned().ok_or("tf")? else {
    return Err("expected tablefunc".into());
  };
  let tf_arg = lat_plan.expr_ref_li[tf_node.arg_li.start as usize];
  let Some(ExprNode::Param(p_slot)) = lat_plan.expr_ir().node(tf_arg) else {
    return Err("expected param".into());
  };
  let Some(Slot::OuterRef(outer_after)) = lat_plan.slot_li.get(*p_slot as usize) else {
    return Err("expected outer ref".into());
  };
  assert_eq!(
    resolve_col_provenance(&lat_plan, tj.left, outer_after.col_slot),
    Some((1, 2)),
    "LATERAL OuterRef must resolve to t1.col2"
  );
  let l_items = &lat_plan.project_item_li[lp_li.start as usize..lp_li.end as usize];
  let Some(ExprNode::Column(proj_t1_slot)) = lat_plan.expr_ir().node(l_items[0].expr) else {
    return Err("expected col".into());
  };
  assert_eq!(
    resolve_col_provenance(&lat_plan, top_j_id, *proj_t1_slot),
    Some((1, 2))
  );
  Ok(())
}

fn like_text_const(
  plan: &mut PlanIr,
  slot: u32,
  pattern: &'static str,
) -> Result<anydb_expr::ExprId, Box<dyn error::Error>> {
  let l = plan.push_expr(ExprNode::Column(slot), TEXT_TY)?;
  let r = plan.push_expr(ExprNode::Text(pattern), TEXT_TY)?;
  Ok(plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Like,
      left: l,
      right: r,
    },
    BOOL_TY,
  )?)
}

fn join_table_order(plan: &PlanIr, id: PlanId) -> Vec<u64> {
  match plan.node(id) {
    Some(PlanNode::Join(join)) => {
      let mut out = join_table_order(plan, join.left);
      out.extend(join_table_order(plan, join.right));
      out
    }
    Some(PlanNode::Scan(scan)) => vec![scan.table_id.get()],
    Some(PlanNode::Filter { input, .. } | PlanNode::Project { input, .. }) => {
      join_table_order(plan, *input)
    }
    _ => Vec::new(),
  }
}

#[test]
fn wildcard_like_filter_drives_join_order() -> TestResult {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let part = push_scan(&mut plan, 1, 2)?;
  let partsupp = push_scan(&mut plan, 2, 3)?;
  let lineitem = push_scan(&mut plan, 3, 3)?;
  let j1 = join_node(&mut plan, JoinKind::Cross, part, partsupp, None)?;
  let j2 = join_node(&mut plan, JoinKind::Cross, j1, lineitem, None)?;
  let like = like_text_const(&mut plan, 1, "%green%")?;
  let e_pk_psk = eq_col(&mut plan, 0, 2)?;
  let e_lk_psk = eq_col(&mut plan, 5, 2)?;
  let e_ls_pss = eq_col(&mut plan, 6, 3)?;
  let e_lk_pk = eq_col(&mut plan, 5, 0)?;
  let pred = and_all(&mut plan, &[like, e_pk_psk, e_lk_psk, e_ls_pss, e_lk_pk])?;
  let filter = plan.push_node(PlanNode::Filter { input: j2, pred })?;
  let proj = push_proj(&mut plan, filter, &[(0, "p_partkey")])?;
  plan.root = proj;

  let mut stats = StatsCatalog::new();
  stats.decode_sys_stats(
    TableId::new(1),
    None,
    &[&encode_pst0_table(
      101,
      200_000,
      &[(1, 200_000, 0, 200_000, &[]), (2, 200_000, 0, 1_500, &[])],
    )],
  )?;
  stats.decode_sys_stats(
    TableId::new(2),
    None,
    &[&encode_pst0_table(
      102,
      800_000,
      &[
        (1, 800_000, 0, 200_000, &[]),
        (2, 800_000, 0, 10_000, &[]),
        (3, 800_000, 0, 800_000, &[]),
      ],
    )],
  )?;
  stats.decode_sys_stats(
    TableId::new(3),
    None,
    &[&encode_pst0_table(
      103,
      6_000_000,
      &[
        (1, 6_000_000, 0, 200_000, &[]),
        (2, 6_000_000, 0, 10_000, &[]),
        (3, 6_000_000, 0, 50, &[]),
      ],
    )],
  )?;

  let report = OptimizerPipeline::reorder_join(&mut plan, &stats);
  assert!(report.changed, "three-way cross join must reorder");
  let Some(PlanNode::Project {
    input: filter_id, ..
  }) = plan.node(plan.root).cloned()
  else {
    return Err("missing root project".into());
  };
  let order = join_table_order(&plan, filter_id);
  assert_eq!(order.len(), 3, "all three relations must remain");
  let join_root = {
    let mut cur = filter_id;
    while let Some(PlanNode::Filter { input, .. }) = plan.node(cur) {
      cur = *input;
    }
    cur
  };
  let Some(PlanNode::Join(top)) = plan.node(join_root).cloned() else {
    return Err("missing top join".into());
  };
  assert!(
    join_tree_has_pair(&plan, top.left, 1, 2) || join_tree_has_pair(&plan, top.right, 1, 2),
    "part filter must join partsupp before lineitem, got order {order:?}"
  );
  assert!(
    !join_tree_has_pair(&plan, top.left, 2, 3) && !join_tree_has_pair(&plan, top.right, 2, 3),
    "lineitem must not join partsupp before the part filter, got order {order:?}"
  );
  Ok(())
}

fn join_tree_has_pair(plan: &PlanIr, id: PlanId, left_table: u64, right_table: u64) -> bool {
  let Some(PlanNode::Join(join)) = plan.node(id) else {
    return false;
  };
  let left_li = join_table_order(plan, join.left);
  let right_li = join_table_order(plan, join.right);
  if (left_li == [left_table] && right_li == [right_table])
    || (left_li == [right_table] && right_li == [left_table])
  {
    return true;
  }
  join_tree_has_pair(plan, join.left, left_table, right_table)
    || join_tree_has_pair(plan, join.right, left_table, right_table)
}

const INT4_TY: ExprTy = ExprTy {
  sql_type: SqlType::Int4,
  nullable: false,
};

enum R9p11bLimit {
  Const(i64),
  CastInt4(i32),
  Dynamic,
}

type LimitJoinResult = Result<(PlanId, PlanId), Box<dyn error::Error>>;

fn r9p11b_limit_join_plan(plan: &mut PlanIr, limit: R9p11bLimit) -> LimitJoinResult {
  let base = push_scan(plan, 1, 2)?;
  let limited = push_scan(plan, 2, 2)?;
  let limit_expr = match limit {
    R9p11bLimit::Const(value) => plan.push_expr(ExprNode::Int8(value), INT_TY)?,
    R9p11bLimit::CastInt4(value) => {
      let arg = plan.push_expr(ExprNode::Int4(value), INT4_TY)?;
      plan.push_expr(
        ExprNode::Cast {
          arg,
          to: SqlType::Int8,
          type_mod: -1,
        },
        INT_TY,
      )?
    }
    R9p11bLimit::Dynamic => plan.push_expr(ExprNode::Column(0), INT_TY)?,
  };
  let limit_id = plan.push_node(PlanNode::Limit {
    input: limited,
    limit: Some(limit_expr),
    offset: None,
    ties: None,
  })?;
  let on = eq_col(plan, 0, 2)?;
  let join = join_node(plan, JoinKind::Inner, base, limit_id, Some(on))?;
  plan.root = join;
  Ok((join, limit_id))
}

fn r9p11b_limit_stats() -> Result<StatsCatalog, Box<dyn error::Error>> {
  let mut stats = StatsCatalog::new();
  stats.decode_sys_stats(
    TableId::new(1),
    None,
    &[&encode_pst0_table(1, 5_000, &[(1, 5_000, 0, 5_000, &[])])],
  )?;
  stats.decode_sys_stats(
    TableId::new(2),
    None,
    &[&encode_pst0_table(
      2,
      100_000,
      &[(1, 100_000, 0, 100_000, &[])],
    )],
  )?;
  Ok(stats)
}

#[test]
fn r9p11b_limit_const_and_cast_fold_to_exact_rows_and_join_order() -> TestResult {
  for (limit, expected_rows, expected_order) in [
    // Probe stays on the left, smaller build input on the right.
    (R9p11bLimit::Const(1), 1.0, vec![1_u64, 2]),
    (R9p11bLimit::CastInt4(10_000), 10_000.0, vec![2_u64, 1]),
  ] {
    let mut plan = PlanIr::new();
    plan.stmt_kind = StmtKind::Select;
    let (_join_id, limit_id) = r9p11b_limit_join_plan(&mut plan, limit)?;
    let stats = r9p11b_limit_stats()?;
    let cost_map = OptimizerPipeline::estimate_cost(&plan.as_ref(), plan.root, &stats, None);
    let rows = cost_map
      .get(&limit_id)
      .map(|cost| cost.row_cnt)
      .ok_or("missing limit cost")?;
    assert!(
      (rows - expected_rows).abs() < 1e-9,
      "limit rows must fold to {expected_rows}, got {rows}"
    );

    let report = OptimizerPipeline::reorder_join(&mut plan, &stats);
    assert!(report.changed, "join with limit leaf must be reordered");
    assert_eq!(
      leaf_order_table_ids(&plan, plan.root),
      expected_order,
      "limit cardinality must drive the build/probe side choice"
    );
  }
  Ok(())
}

#[test]
fn r9p11b_non_const_limit_stays_conservative() -> TestResult {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let (_join_id, limit_id) = r9p11b_limit_join_plan(&mut plan, R9p11bLimit::Dynamic)?;
  let stats = r9p11b_limit_stats()?;
  let cost_map = OptimizerPipeline::estimate_cost(&plan.as_ref(), plan.root, &stats, None);
  let rows = cost_map
    .get(&limit_id)
    .map(|cost| cost.row_cnt)
    .ok_or("missing limit cost")?;
  assert_eq!(
    rows, 100_000.0,
    "non-constant limit must keep the child row count"
  );
  let report = OptimizerPipeline::reorder_join(&mut plan, &stats);
  assert!(report.changed, "join with limit leaf must be reordered");
  assert_eq!(
    leaf_order_table_ids(&plan, plan.root),
    vec![2, 1],
    "unbounded dynamic limit must stay the larger probe side"
  );
  Ok(())
}

#[test]
fn r9p11b_distinct_aggregate_and_opaque_fallback_estimates() -> TestResult {
  let mut stats = StatsCatalog::new();
  stats.decode_sys_stats(
    TableId::new(1),
    None,
    &[&encode_pst0_table(1, 100_000, &[(1, 100_000, 0, 10, &[])])],
  )?;

  // Plain DISTINCT uses column NDV instead of a fixed 0.5 multiplier.
  let mut distinct_plan = PlanIr::new();
  distinct_plan.stmt_kind = StmtKind::Select;
  let scan = push_scan(&mut distinct_plan, 1, 1)?;
  let distinct = distinct_plan.push_node(PlanNode::Distinct {
    input: scan,
    on_li: 0..0,
  })?;
  distinct_plan.root = distinct;
  let cost_map =
    OptimizerPipeline::estimate_cost(&distinct_plan.as_ref(), distinct_plan.root, &stats, None);
  assert_eq!(
    cost_map.get(&distinct).map(|cost| cost.row_cnt),
    Some(10.0),
    "distinct rows must follow NDV"
  );
  let no_stats = OptimizerPipeline::estimate_cost(
    &distinct_plan.as_ref(),
    distinct_plan.root,
    &NoStatsCatalog,
    None,
  );
  assert_eq!(
    no_stats.get(&distinct).map(|cost| cost.row_cnt),
    Some(DEFAULT_ROW_CNT),
    "distinct without stats must stay at the conservative child count"
  );

  // Grouped aggregate follows the same conservative fallback.
  let mut agg_plan = PlanIr::new();
  agg_plan.stmt_kind = StmtKind::Select;
  let scan = push_scan(&mut agg_plan, 1, 1)?;
  let group_expr = agg_plan.push_expr(ExprNode::Column(0), INT_TY)?;
  let group_ref = agg_plan.push_expr_ref(group_expr)?;
  let agg = agg_plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: scan,
    group_li: group_ref..group_ref.saturating_add(1),
    agg_li: 0..0,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  agg_plan.root = agg;
  let cost_map = OptimizerPipeline::estimate_cost(&agg_plan.as_ref(), agg_plan.root, &stats, None);
  assert_eq!(
    cost_map.get(&agg).map(|cost| cost.row_cnt),
    Some(10.0),
    "grouped aggregate rows must follow NDV"
  );
  let no_stats =
    OptimizerPipeline::estimate_cost(&agg_plan.as_ref(), agg_plan.root, &NoStatsCatalog, None);
  assert_eq!(
    no_stats.get(&agg).map(|cost| cost.row_cnt),
    Some(DEFAULT_ROW_CNT),
    "grouped aggregate without stats must keep the conservative child count"
  );

  // Opaque scans share the missing-stats default instead of a fixed 100 rows.
  let mut view_plan = PlanIr::new();
  view_plan.stmt_kind = StmtKind::Select;
  let view = view_plan.push_node(PlanNode::ViewScan(ViewScanNode {
    view_id: 7,
    col_len: 2,
    filter: None,
  }))?;
  view_plan.root = view;
  let cost_map =
    OptimizerPipeline::estimate_cost(&view_plan.as_ref(), view_plan.root, &stats, None);
  let view_cost = cost_map.get(&view).ok_or("missing view cost")?;
  assert_eq!(view_cost.row_cnt, DEFAULT_ROW_CNT);
  assert_eq!(view_cost.width, 16.0);
  Ok(())
}

fn collect_plan_id_li(plan: &PlanIr, root: PlanId) -> Vec<PlanId> {
  let mut out = Vec::new();
  let mut seen = Vec::new();
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    if seen.contains(&id) {
      continue;
    }
    seen.push(id);
    out.push(id);
    if let Some(node) = plan.node(id) {
      match node {
        PlanNode::Filter { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Lateral { input, .. } => stack.push(*input),
        PlanNode::Aggregate(agg) => stack.push(agg.input),
        PlanNode::Window(win) => stack.push(win.input),
        PlanNode::Join(join) => {
          stack.push(join.left);
          stack.push(join.right);
        }
        _ => {}
      }
    }
  }
  out
}

fn expr_column_cnt(plan: &PlanIr, root: anydb_expr::ExprId) -> usize {
  let mut cnt = 0usize;
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let Some(node) = plan.expr_ir().node(id) else {
      continue;
    };
    if matches!(node, ExprNode::Column(_)) {
      cnt += 1;
    }
    match node {
      ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
        stack.push(*arg);
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        stack.push(*left);
        stack.push(*right);
      }
      ExprNode::Case { when_li, default } => {
        stack.push(*default);
        if let Some(arg_li) = plan.expr_ir().arg_slice(when_li.clone()) {
          stack.extend_from_slice(arg_li);
        }
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        if let Some(arg_li) = plan.expr_ir().arg_slice(range.clone()) {
          stack.extend_from_slice(arg_li);
        }
      }
      _ => {}
    }
  }
  cnt
}

#[test]
fn r10p1_nested_join_on_slots_shift_into_flattened_space() -> TestResult {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let a = push_scan(&mut plan, 10, 2)?;
  let b = push_scan(&mut plan, 20, 1)?;
  let c = push_scan(&mut plan, 30, 1)?;
  // Inner join predicate is relative to the [b, c] subtree.
  let inner_on = eq_col(&mut plan, 0, 1)?;
  let bc = join_node(&mut plan, JoinKind::Inner, b, c, Some(inner_on))?;
  let outer_on = eq_int_const(&mut plan, 0, 10)?;
  let root = join_node(&mut plan, JoinKind::Inner, a, bc, Some(outer_on))?;
  plan.root = root;

  let _ = OptimizerPipeline::reorder_join(&mut plan, &NoStatsCatalog);

  let mut join_eq_prov_li = Vec::new();
  let mut scan_a = None;
  for id in collect_plan_id_li(&plan, plan.root) {
    match plan.node(id) {
      Some(PlanNode::Scan(scan)) if scan.table_id.get() == 10 => scan_a = Some(id),
      Some(PlanNode::Join(join)) => {
        if let Some(on) = join.on
          && let Some(ExprNode::Binary {
            op: BinaryOp::Eq,
            left,
            right,
          }) = plan.expr_ir().node(on)
          && let (Some(ExprNode::Column(ls)), Some(ExprNode::Column(rs))) =
            (plan.expr_ir().node(*left), plan.expr_ir().node(*right))
          && let (Some(lp), Some(rp)) = (
            resolve_col_provenance(&plan, id, *ls),
            resolve_col_provenance(&plan, id, *rs),
          )
        {
          let mut pair = [lp, rp];
          pair.sort_unstable();
          join_eq_prov_li.push(pair);
        }
      }
      _ => {}
    }
  }
  assert!(
    join_eq_prov_li.contains(&[(20, 1), (30, 1)]),
    "inner join predicate must target b.id = c.id after flattening: {join_eq_prov_li:?}"
  );

  let scan_a = scan_a.ok_or("scan a missing")?;
  let Some(PlanNode::Scan(scan)) = plan.node(scan_a) else {
    return Err("scan a missing".into());
  };
  let filter = scan.filter.ok_or("a.x = 10 filter missing")?;
  assert_eq!(
    expr_column_cnt(&plan, filter),
    1,
    "outer single-leaf filter must not become an a self-join"
  );
  Ok(())
}

#[test]
fn r10p1_left_join_lateral_is_not_wrapped_by_inner_filter() -> TestResult {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let a = push_scan(&mut plan, 10, 1)?;
  let b = push_scan(&mut plan, 20, 1)?;
  let lateral = plan.push_node(PlanNode::Lateral {
    input: b,
    depth: 1,
  })?;
  // References the lateral output (slot 1) only.
  let on = eq_int_const(&mut plan, 1, 10)?;
  let root = join_node(&mut plan, JoinKind::Left, a, lateral, Some(on))?;
  plan.root = root;

  let _ = OptimizerPipeline::reorder_join(&mut plan, &NoStatsCatalog);

  let mut left_join = None;
  for id in collect_plan_id_li(&plan, plan.root) {
    if let Some(PlanNode::Join(join)) = plan.node(id)
      && join.kind == JoinKind::Left
    {
      left_join = Some((id, join.right, join.on));
      break;
    }
  }
  let (_, right, on) = left_join.ok_or("left join missing")?;
  assert!(
    matches!(plan.node(right), Some(PlanNode::Lateral { .. })),
    "LATERAL right child must stay unwrapped"
  );
  assert!(
    on.is_some(),
    "inner-only condition must remain on the left join"
  );
  Ok(())
}

#[test]
fn r10p1_rls_scan_keeps_user_filter_separate() -> TestResult {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let secret = push_scan(&mut plan, 10, 1)?;
  let policy = eq_int_const(&mut plan, 0, 0)?;
  if let Some(PlanNode::Scan(scan)) = plan.node_mut(secret) {
    scan.filter = Some(policy);
  }
  plan.mark_rls_scan(secret);
  let pub_scan = push_scan(&mut plan, 20, 1)?;
  let join = join_node(&mut plan, JoinKind::Cross, secret, pub_scan, None)?;
  let user_pred = eq_int_const(&mut plan, 0, 1)?;
  let root = plan.push_node(PlanNode::Filter {
    input: join,
    pred: user_pred,
  })?;
  plan.root = root;

  let _ = OptimizerPipeline::reorder_join(&mut plan, &NoStatsCatalog);

  let Some(PlanNode::Scan(scan)) = plan.node(secret) else {
    return Err("rls scan missing".into());
  };
  assert!(plan.is_rls_scan(secret));
  assert_eq!(
    scan.filter,
    Some(policy),
    "user predicate must not fuse into the RLS scan filter"
  );
  let separate = collect_plan_id_li(&plan, plan.root).into_iter().any(|id| {
    matches!(
      plan.node(id),
      Some(PlanNode::Filter { input, pred }) if *input == secret && *pred == user_pred
    )
  });
  assert!(
    separate,
    "user predicate must sit in a Filter node above the RLS scan"
  );
  Ok(())
}
