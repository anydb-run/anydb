//! Unit tests for `SYS_STATS` decoding, join-order optimization and semantic boundaries.

use std::{error, num::NonZeroU32};

use anydb_base::{ColId, DatabaseId, Datum, LockStrength, LockWait, OrgId, SchemaId, TableId};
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
  stats::{TableSample, frequency_key},
};
use anydb_spi_type::SqlType;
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
        assert!(
          matches!(
            join.on.and_then(|id| plan.expr_ir().node(id)),
            Some(ExprNode::Binary {
              op: BinaryOp::Eq,
              ..
            })
          ),
          "join predicate must become an equi-join"
        );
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

use crate::stats::encode_table;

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

  let table_raw = encode_table(1001, 5_000, &[(1, 5_000, 0, 5_000, &[])])?;
  let col3_raw = encode_table(1001, 5_000, &[(3, 5_000, 250, 5, &[("EUROPE", 1_000)])])?;

  let mut catalog = StatsCatalog::new();
  let mut sample = TableSample::decode(&table_raw)?;
  assert!(!sample.contains(ColId::new(3)));
  assert!(matches!(
    sample.merge_column(ColId::new(3), &table_raw),
    Err(anydb_plan::Error::InvalidPlan("SYS_STATS column mismatch"))
  ));
  let combined = encode_table(1001, 5, &[(3, 5, 0, 1, &[]), (4, 5, 0, 1, &[])])?;
  assert!(matches!(
    sample.merge_column(ColId::new(3), &combined),
    Err(anydb_plan::Error::InvalidPlan("SYS_STATS column mismatch"))
  ));
  assert!(!sample.contains(ColId::new(3)));
  sample.merge_column(ColId::new(3), &col3_raw)?;
  catalog.insert_sample(TableId::new(42), Some(&meta), sample)?;
  assert!(catalog.col_stat(TableId::new(42), ColId::new(2)).is_none());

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
  let europe_key = frequency_key(Datum::Text("EUROPE"), SqlType::Text)?;
  assert_eq!(
    col3.top_n.as_ref().and_then(|top| top.count(&europe_key)),
    Some(1_000)
  );

  // Corrupt payload fails cleanly without panicking; empty catalog falls back.
  assert!(matches!(
    TableSample::decode(b"BAD!"),
    Err(anydb_plan::Error::InvalidPlan(_))
  ));
  let mut sample = TableSample::decode(&table_raw)?;
  assert!(matches!(
    sample.merge_column(ColId::new(3), &encode_table(999, 5, &[(3, 5, 0, 1, &[])])?),
    Err(anydb_plan::Error::InvalidPlan(
      "SYS_STATS physical table mismatch"
    ))
  ));
  meta.constraint_li[0].col_li.clear();
  assert!(matches!(
    catalog.insert_sample(TableId::new(42), Some(&meta), sample),
    Err(anydb_plan::Error::Catalog(_))
  ));
  assert_eq!(
    catalog
      .col_stat(TableId::new(42), ColId::new(3))
      .map(|col| col.ndv),
    Some(5)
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
  stats.insert_sample(
    TableId::new(1),
    None,
    TableSample::decode(&encode_table(
      101,
      200_000,
      &[(1, 200_000, 0, 200_000, &[]), (2, 200_000, 0, 50, &[])],
    )?)?,
  )?;
  stats.insert_sample(
    TableId::new(2),
    None,
    TableSample::decode(&encode_table(
      102,
      10_000,
      &[(1, 10_000, 0, 10_000, &[]), (2, 10_000, 0, 25, &[])],
    )?)?,
  )?;
  stats.insert_sample(
    TableId::new(3),
    None,
    TableSample::decode(&encode_table(
      103,
      800_000,
      &[(1, 800_000, 0, 200_000, &[]), (2, 800_000, 0, 10_000, &[])],
    )?)?,
  )?;
  stats.insert_sample(
    TableId::new(4),
    None,
    TableSample::decode(&encode_table(
      104,
      25,
      &[(1, 25, 0, 25, &[]), (2, 25, 0, 5, &[])],
    )?)?,
  )?;
  stats.insert_sample(
    TableId::new(5),
    None,
    TableSample::decode(&encode_table(
      105,
      5,
      &[(1, 5, 0, 5, &[]), (2, 5, 0, 5, &[("EUROPE", 1)])],
    )?)?,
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

#[path = "join_reorder_test/boundary_limit.rs"]
mod boundary_limit;

#[test]
fn partial_analyze_preserves_each_columns_sample_size() -> TestResult {
  let mut catalog = StatsCatalog::default();
  let id = TableId::new(7);
  let mut sample = TableSample::decode(&encode_table(7, 100, &[])?)?;
  sample.merge_column(
    ColId::new(1),
    &encode_table(7, 10, &[(1, 10, 5, 1, &[("a", 5)])])?,
  )?;
  catalog.insert_sample(id, None, sample)?;
  let col = catalog.col_stat(id, ColId::new(1)).unwrap();
  assert_eq!(col.null_frac, 0.5);
  let key = frequency_key(Datum::Text("a"), SqlType::Text)?;
  assert_eq!(col.selectivity_eq_bytes(&key), 0.5);
  Ok(())
}
