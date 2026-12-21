//! Tests for cross-table `OR` single-relation extraction (TPC-H Q7 shape),
//! wildcard `LIKE` selectivity fallback, and transitive equi-join closure with
//! build-side orientation (TPC-H Q9 shape).

use core::num::NonZeroU32;
use std::error;

use anydb_base::{ColId, DatabaseId, OrgId, RoleId, SchemaId, ScopeId, SqlType, TableId, TierPolicy};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta,
};
use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId};
use anydb_plan::{
  ExprTy, NoStatsCatalog, PlanId, PlanIr, PlanNode, Slot, StatsCatalog, StmtKind,
  ir::{BoundValue, JoinNode, ProjectItem, ScanNode},
  opt::{JoinEdge, OptimizerPipeline, RelStat, factor_or_predicates, reorder},
};
use anydb_sql_ir::JoinKind;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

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
  nullable: true,
};

type ColStatSeed<'a> = (i64, u64, u64, u64, &'a [(&'a str, u64)]);

fn encode_pst0_table(phys_id: i64, row_cnt: u64, col_li: &[ColStatSeed<'_>]) -> Vec<u8> {
  let mut out = Vec::new();
  out.extend_from_slice(b"PST0");
  out.push(3);
  out.extend_from_slice(&phys_id.to_le_bytes());
  out.extend_from_slice(&row_cnt.to_le_bytes());
  out.extend_from_slice(&(col_li.len() as u32).to_le_bytes());
  for &(col_id, col_rows, null_cnt, ndv, mcv_li) in col_li {
    out.extend_from_slice(&col_id.to_le_bytes());
    out.extend_from_slice(&col_rows.to_le_bytes());
    out.extend_from_slice(&null_cnt.to_le_bytes());
    out.extend_from_slice(&ndv.to_le_bytes());
    out.push(0);
    out.push(0);
    out.extend_from_slice(&(mcv_li.len() as u32).to_le_bytes());
    for &(val, cnt) in mcv_li {
      out.extend_from_slice(&(val.len() as u32).to_le_bytes());
      out.extend_from_slice(val.as_bytes());
      out.extend_from_slice(&cnt.to_le_bytes());
    }
  }
  out
}

fn push_scan(plan: &mut PlanIr, table_id: u64, col_cnt: u32) -> TestResult<PlanId> {
  push_scan_pk(plan, table_id, col_cnt, Some(0))
}

fn push_scan_pk(
  plan: &mut PlanIr,
  table_id: u64,
  col_cnt: u32,
  key_slot: Option<u32>,
) -> TestResult<PlanId> {
  let start = u32::try_from(plan.col_ref_li.len())?;
  for idx in 1..=col_cnt {
    plan.push_col_ref(ColId::new(idx))?;
  }
  let end = u32::try_from(plan.col_ref_li.len())?;
  Ok(plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(table_id),
    schema_sig: 1,
    scope_id: None,
    col_li: start..end,
    key_slot,
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: Default::default(),
    order_li: Vec::new(),
  })))?)
}

fn push_join(
  plan: &mut PlanIr,
  kind: JoinKind,
  left: PlanId,
  right: PlanId,
  on: Option<ExprId>,
) -> TestResult<PlanId> {
  Ok(plan.push_node(PlanNode::Join(JoinNode {
    kind,
    left,
    right,
    on,
  }))?)
}

fn push_proj(plan: &mut PlanIr, input: PlanId, slot: u32, name: &str) -> TestResult<PlanId> {
  let expr = plan.push_expr(ExprNode::Column(slot), INT_TY)?;
  let name_id = plan.push_name(name)?;
  let item = plan.push_project_item(ProjectItem { expr, name_id })?;
  Ok(plan.push_node(PlanNode::Project {
    input,
    item_li: item..item.saturating_add(1),
  })?)
}

fn eq_col(plan: &mut PlanIr, left: u32, right: u32) -> TestResult<ExprId> {
  let l = plan.push_expr(ExprNode::Column(left), INT_TY)?;
  let r = plan.push_expr(ExprNode::Column(right), INT_TY)?;
  Ok(plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: l,
      right: r,
    },
    BOOL_TY,
  )?)
}

fn rtrim_eq_text(plan: &mut PlanIr, slot: u32, value: &str) -> TestResult<ExprId> {
  let col = plan.push_expr(ExprNode::Column(slot), TEXT_TY)?;
  let start = plan.mark_expr_arg();
  plan.push_expr_arg(col)?;
  let arg_li = plan.expr_arg_range_tail(start)?;
  let trimmed = plan.push_expr(
    ExprNode::FuncCall {
      id: FuncId::Rtrim,
      arg_li,
    },
    TEXT_TY,
  )?;
  let lit_slot = plan.push_slot(Slot::Literal(BoundValue::Text(String::from(value))))?;
  let lit = plan.push_expr(ExprNode::Param(lit_slot), TEXT_TY)?;
  Ok(plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: trimmed,
      right: lit,
    },
    BOOL_TY,
  )?)
}

fn and_all(plan: &mut PlanIr, li: &[ExprId]) -> TestResult<ExprId> {
  let [first, rest @ ..] = li else {
    return Err("empty conjunct list".into());
  };
  let mut acc = *first;
  for &expr in rest {
    acc = plan.push_expr(ExprNode::And(acc, expr), BOOL_TY)?;
  }
  Ok(acc)
}

fn or_expr(plan: &mut PlanIr, left: ExprId, right: ExprId) -> TestResult<ExprId> {
  Ok(plan.push_expr(ExprNode::Or(left, right), BOOL_TY)?)
}

fn like_literal(plan: &mut PlanIr, slot: u32, pattern: &str) -> TestResult<ExprId> {
  let col = plan.push_expr(ExprNode::Column(slot), TEXT_TY)?;
  let lit_slot = plan.push_slot(Slot::Literal(BoundValue::Text(String::from(pattern))))?;
  let lit = plan.push_expr(ExprNode::Param(lit_slot), TEXT_TY)?;
  Ok(plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Like,
      left: col,
      right: lit,
    },
    BOOL_TY,
  )?)
}

fn collect_text_literal_li(plan: &PlanIr, root: ExprId) -> Vec<String> {
  let mut out = Vec::new();
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let Some(node) = plan.expr_ir().node(id) else {
      continue;
    };
    match node {
      ExprNode::Param(slot) => {
        if let Some(Slot::Literal(BoundValue::Text(text))) = plan.slot_li.get(*slot as usize) {
          out.push(text.clone());
        }
      }
      ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
        stack.push(*arg);
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right) => {
        stack.push(*left);
        stack.push(*right);
      }
      ExprNode::FuncCall { arg_li, .. } => {
        if let Some(slice) = plan.expr_ir().arg_slice(arg_li.clone()) {
          stack.extend_from_slice(slice);
        }
      }
      _ => {}
    }
  }
  out
}

fn leaf_filter_li(plan: &PlanIr, table_id: u64) -> Vec<ExprId> {
  let mut out = Vec::new();
  for node in &plan.node_li {
    if let PlanNode::Scan(scan) = node
      && scan.table_id.get() == table_id
      && let Some(filter) = scan.filter
    {
      out.push(filter);
    }
  }
  out
}

fn collect_table_set(plan: &PlanIr, id: PlanId, out: &mut Vec<u64>) {
  match plan.node(id) {
    Some(PlanNode::Scan(scan)) => out.push(scan.table_id.get()),
    Some(PlanNode::Filter { input, .. } | PlanNode::Project { input, .. }) => {
      collect_table_set(plan, *input, out);
    }
    Some(PlanNode::Join(join)) => {
      collect_table_set(plan, join.left, out);
      collect_table_set(plan, join.right, out);
    }
    _ => {}
  }
}

fn has_join_subset(plan: &PlanIr, id: PlanId, expected: &[u64]) -> bool {
  let Some(node) = plan.node(id) else {
    return false;
  };
  match node {
    PlanNode::Join(join) => {
      let mut got = Vec::new();
      collect_table_set(plan, id, &mut got);
      got.sort_unstable();
      if got == expected {
        return true;
      }
      has_join_subset(plan, join.left, expected) || has_join_subset(plan, join.right, expected)
    }
    PlanNode::Filter { input, .. } | PlanNode::Project { input, .. } => {
      has_join_subset(plan, *input, expected)
    }
    _ => false,
  }
}

fn count_top_conjunct(plan: &PlanIr, root: ExprId) -> usize {
  match plan.expr_ir().node(root) {
    Some(ExprNode::And(left, right)) => {
      count_top_conjunct(plan, *left) + count_top_conjunct(plan, *right)
    }
    Some(_) => 1,
    None => 0,
  }
}

fn has_cross_join(plan: &PlanIr, id: PlanId) -> bool {
  match plan.node(id) {
    Some(PlanNode::Join(join)) => {
      join.kind == JoinKind::Cross
        || join.on.is_none()
        || has_cross_join(plan, join.left)
        || has_cross_join(plan, join.right)
    }
    Some(PlanNode::Filter { input, .. } | PlanNode::Project { input, .. }) => {
      has_cross_join(plan, *input)
    }
    _ => false,
  }
}

#[test]
fn q7_cross_table_or_extracts_single_rel_filters_and_is_idempotent() -> TestResult {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  // supplier(0..2), lineitem(2..4), orders(4..6), customer(6..8), n1(8..10), n2(10..12)
  let supplier = push_scan(&mut plan, 1, 2)?;
  let lineitem = push_scan(&mut plan, 2, 2)?;
  let orders = push_scan(&mut plan, 3, 2)?;
  let customer = push_scan(&mut plan, 4, 2)?;
  let n1 = push_scan(&mut plan, 5, 2)?;
  let n2 = push_scan(&mut plan, 6, 2)?;

  let j1 = push_join(&mut plan, JoinKind::Cross, supplier, lineitem, None)?;
  let j2 = push_join(&mut plan, JoinKind::Cross, j1, orders, None)?;
  let j3 = push_join(&mut plan, JoinKind::Cross, j2, customer, None)?;
  let j4 = push_join(&mut plan, JoinKind::Cross, j3, n1, None)?;
  let j5 = push_join(&mut plan, JoinKind::Cross, j4, n2, None)?;

  let n1_japan = rtrim_eq_text(&mut plan, 9, "JAPAN")?;
  let n2_india = rtrim_eq_text(&mut plan, 11, "INDIA")?;
  let n1_india = rtrim_eq_text(&mut plan, 9, "INDIA")?;
  let n2_japan = rtrim_eq_text(&mut plan, 11, "JAPAN")?;
  let b1 = and_all(&mut plan, &[n1_japan, n2_india])?;
  let b2 = and_all(&mut plan, &[n1_india, n2_japan])?;
  let cross_or = or_expr(&mut plan, b1, b2)?;

  let eq_sl = eq_col(&mut plan, 0, 2)?;
  let eq_ol = eq_col(&mut plan, 4, 3)?;
  let eq_co = eq_col(&mut plan, 6, 5)?;
  let eq_sn1 = eq_col(&mut plan, 1, 8)?;
  let eq_cn2 = eq_col(&mut plan, 7, 10)?;
  let pred = and_all(&mut plan, &[eq_sl, eq_ol, eq_co, eq_sn1, eq_cn2, cross_or])?;
  let filter = plan.push_node(PlanNode::Filter { input: j5, pred })?;
  let root = push_proj(&mut plan, filter, 9, "supp_nation")?;
  plan.root = root;

  assert!(factor_or_predicates(&mut plan));
  let node_cnt_after_first = plan.expr_node_li.len();
  // Second pass must be strictly idempotent.
  assert!(!factor_or_predicates(&mut plan));
  assert_eq!(plan.expr_node_li.len(), node_cnt_after_first);

  let Some(PlanNode::Filter { pred: after, .. }) = plan.node(filter) else {
    return Err("expected filter node".into());
  };
  // Original 5 join equalities + original OR + 2 implied single-relation ORs.
  assert_eq!(count_top_conjunct(&plan, *after), 8);

  let _ = OptimizerPipeline::reorder_join(&mut plan, &NoStatsCatalog);
  for table_id in [5_u64, 6_u64] {
    let f_li = leaf_filter_li(&plan, table_id);
    assert_eq!(f_li.len(), 1, "nation table {table_id} must get one leaf filter");
    let lit_li = collect_text_literal_li(&plan, f_li[0]);
    assert!(lit_li.iter().any(|s| s == "JAPAN"));
    assert!(lit_li.iter().any(|s| s == "INDIA"));
  }
  Ok(())
}

#[test]
fn q7_cross_table_or_deduplicates_and_skips_uncovered_branch() -> TestResult {
  let mut plan = PlanIr::new();
  let n1 = push_scan(&mut plan, 5, 2)?;
  let n2 = push_scan(&mut plan, 6, 2)?;
  let join = push_join(&mut plan, JoinKind::Cross, n1, n2, None)?;

  let n1_j0 = rtrim_eq_text(&mut plan, 1, "JAPAN")?;
  let n2_i0 = rtrim_eq_text(&mut plan, 3, "INDIA")?;
  let b0 = and_all(&mut plan, &[n1_j0, n2_i0])?;
  let n1_j1 = rtrim_eq_text(&mut plan, 1, "JAPAN")?;
  let n2_c1 = rtrim_eq_text(&mut plan, 3, "CHINA")?;
  let b1 = and_all(&mut plan, &[n1_j1, n2_c1])?;
  let b2 = rtrim_eq_text(&mut plan, 1, "INDIA")?;
  let p01 = or_expr(&mut plan, b0, b1)?;
  let pred = or_expr(&mut plan, p01, b2)?;
  let root = plan.push_node(PlanNode::Filter { input: join, pred })?;
  plan.root = root;

  assert!(factor_or_predicates(&mut plan));
  let Some(PlanNode::Filter { pred: after, .. }) = plan.node(root) else {
    return Err("expected filter node".into());
  };
  // Only n1 is covered by all 3 branches; n2 is omitted from b2.
  assert_eq!(count_top_conjunct(&plan, *after), 2);
  let Some(ExprNode::And(_, implied_n1)) = plan.expr_ir().node(*after) else {
    return Err("expected original OR AND implied n1".into());
  };
  let lit_li = collect_text_literal_li(&plan, *implied_n1);
  assert_eq!(lit_li.len(), 2, "duplicate 'JAPAN' must be deduplicated");
  assert!(lit_li.iter().any(|s| s == "JAPAN"));
  assert!(lit_li.iter().any(|s| s == "INDIA"));
  assert!(!factor_or_predicates(&mut plan));
  Ok(())
}

#[test]
fn single_table_or_is_not_duplicated() -> TestResult {
  let mut plan = PlanIr::new();
  let scan = push_scan(&mut plan, 1, 2)?;
  let a1 = rtrim_eq_text(&mut plan, 0, "A")?;
  let b1 = rtrim_eq_text(&mut plan, 1, "X")?;
  let a2 = rtrim_eq_text(&mut plan, 0, "B")?;
  let b2 = rtrim_eq_text(&mut plan, 1, "Y")?;
  let left = and_all(&mut plan, &[a1, b1])?;
  let right = and_all(&mut plan, &[a2, b2])?;
  let pred = or_expr(&mut plan, left, right)?;
  plan.root = plan.push_node(PlanNode::Filter { input: scan, pred })?;

  let before = plan.expr_node_li.len();
  assert!(!factor_or_predicates(&mut plan));
  assert_eq!(plan.expr_node_li.len(), before);
  Ok(())
}

#[test]
fn like_leading_wildcard_uses_default_match_selectivity() -> TestResult {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let scan = push_scan(&mut plan, 1, 2)?;
  let like = like_literal(&mut plan, 1, "%dim%")?;
  let root = plan.push_node(PlanNode::Filter {
    input: scan,
    pred: like,
  })?;
  plan.root = root;

  let mut stats_with_col = StatsCatalog::new();
  stats_with_col.decode_sys_stats(
    TableId::new(1),
    None,
    &[&encode_pst0_table(
      1,
      200_000,
      &[(1, 200_000, 0, 200_000, &[]), (2, 200_000, 0, 200_000, &[])],
    )],
  )?;
  let cost_with = OptimizerPipeline::estimate_cost(&plan.as_ref(), root, &stats_with_col, None);
  let rows_with = cost_with.get(&root).map_or(0.0, |c| c.row_cnt);
  assert!(
    (rows_with - 10_000.0).abs() < 1e-3,
    "expected 200_000 * 0.05 = 10000 rows with col_stat, got {rows_with}"
  );

  let mut stats_no_col = StatsCatalog::new();
  stats_no_col.decode_sys_stats(TableId::new(1), None, &[&encode_pst0_table(1, 200_000, &[])])?;
  let cost_without = OptimizerPipeline::estimate_cost(&plan.as_ref(), root, &stats_no_col, None);
  let rows_without = cost_without.get(&root).map_or(0.0, |c| c.row_cnt);
  assert!(
    (rows_without - 10_000.0).abs() < 1e-3,
    "expected 200_000 * 0.05 = 10000 rows without col_stat, got {rows_without}"
  );
  Ok(())
}

#[test]
fn like_param_and_exact_fallback_selectivity() -> TestResult {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let scan = push_scan(&mut plan, 1, 2)?;
  let col = plan.push_expr(ExprNode::Column(1), TEXT_TY)?;
  let p_slot = plan.push_slot(Slot::Param(0))?;
  let param = plan.push_expr(ExprNode::Param(p_slot), TEXT_TY)?;
  let like_param = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Like,
      left: col,
      right: param,
    },
    BOOL_TY,
  )?;
  let root_param = plan.push_node(PlanNode::Filter {
    input: scan,
    pred: like_param,
  })?;

  let mut stats = StatsCatalog::new();
  stats.decode_sys_stats(
    TableId::new(1),
    None,
    &[&encode_pst0_table(
      1,
      200_000,
      &[(1, 200_000, 0, 200_000, &[]), (2, 200_000, 0, 200_000, &[])],
    )],
  )?;
  let cost_param = OptimizerPipeline::estimate_cost(&plan.as_ref(), root_param, &stats, None);
  let rows_param = cost_param.get(&root_param).map_or(0.0, |c| c.row_cnt);
  assert!(
    (rows_param - 10_000.0).abs() < 1e-3,
    "non-constant LIKE pattern must use DEFAULT_MATCH_SELECTIVITY (0.05), got {rows_param}"
  );

  let exact_like = like_literal(&mut plan, 1, "dim")?;
  let root_exact = plan.push_node(PlanNode::Filter {
    input: scan,
    pred: exact_like,
  })?;
  let mut stats_no_col = StatsCatalog::new();
  stats_no_col.decode_sys_stats(TableId::new(1), None, &[&encode_pst0_table(1, 200_000, &[])])?;
  let cost_exact =
    OptimizerPipeline::estimate_cost(&plan.as_ref(), root_exact, &stats_no_col, None);
  let rows_exact = cost_exact.get(&root_exact).map_or(0.0, |c| c.row_cnt);
  assert!(
    (rows_exact - 20_000.0).abs() < 1e-3,
    "wildcard-free LIKE without col_stat must use DEFAULT_POINT_SELECTIVITY, got {rows_exact}"
  );
  Ok(())
}

#[test]
fn q9_star_schema_joins_dimensions_before_lineitem_with_smaller_build_side() -> TestResult {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  // part(0..2), partsupp(2..4), supplier(4..6), nation(6..8), orders(8..10), lineitem(10..13)
  let part = push_scan(&mut plan, 1, 2)?;
  let partsupp = push_scan(&mut plan, 2, 2)?;
  let supplier = push_scan(&mut plan, 3, 2)?;
  let nation = push_scan(&mut plan, 4, 2)?;
  let orders = push_scan(&mut plan, 5, 2)?;
  // `lineitem` has composite PK `(l_orderkey, l_linenumber)`, not `l_partkey`.
  let lineitem = push_scan_pk(&mut plan, 6, 3, None)?;

  let j1 = push_join(&mut plan, JoinKind::Cross, part, partsupp, None)?;
  let j2 = push_join(&mut plan, JoinKind::Cross, j1, supplier, None)?;
  let j3 = push_join(&mut plan, JoinKind::Cross, j2, nation, None)?;
  let j4 = push_join(&mut plan, JoinKind::Cross, j3, orders, None)?;
  let j5 = push_join(&mut plan, JoinKind::Cross, j4, lineitem, None)?;

  // Exact TPC-H Q9 predicate shape: no direct p_partkey = ps_partkey or ps_suppkey = s_suppkey.
  let like = like_literal(&mut plan, 1, "%dim%")?;
  let eq_s_l = eq_col(&mut plan, 4, 11)?;
  let eq_pss_l = eq_col(&mut plan, 3, 11)?;
  let eq_psp_l = eq_col(&mut plan, 2, 10)?;
  let eq_p_l = eq_col(&mut plan, 0, 10)?;
  let eq_o_l = eq_col(&mut plan, 8, 12)?;
  let eq_s_n = eq_col(&mut plan, 5, 6)?;
  let pred = and_all(&mut plan, &[like, eq_s_l, eq_pss_l, eq_psp_l, eq_p_l, eq_o_l, eq_s_n])?;
  let filter = plan.push_node(PlanNode::Filter { input: j5, pred })?;
  plan.root = push_proj(&mut plan, filter, 10, "l_partkey")?;

  let mut stats = StatsCatalog::new();
  stats.decode_sys_stats(
    TableId::new(1),
    None,
    &[&encode_pst0_table(
      1,
      200_000,
      &[(1, 200_000, 0, 200_000, &[]), (2, 200_000, 0, 200_000, &[])],
    )],
  )?;
  let partsupp_meta = TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(2),
    name: "partsupp".into(),
    pg_oid: FIRST_USER_OID + 2,
    phys_table_id: 2,
    scope_id: Some(ScopeId::new(1)),
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "ps_partkey", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "ps_suppkey", SqlType::Int8),
    ],
    constraint_li: vec![ConstraintMeta {
      name: "pk_partsupp".into(),
      pg_oid: NonZeroU32::new(1).ok_or("nz")?,
      kind: ConstraintKind::PrimaryKey,
      conenforced: true,
      convalidated: true,
      conperiod: false,
      col_li: vec![ColId::new(1), ColId::new(2)],
      expr_raw: None,
    }],
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  };
  stats.decode_sys_stats(
    TableId::new(2),
    Some(&partsupp_meta),
    &[&encode_pst0_table(
      2,
      800_000,
      &[(1, 800_000, 0, 200_000, &[]), (2, 800_000, 0, 10_000, &[])],
    )],
  )?;
  stats.decode_sys_stats(
    TableId::new(3),
    None,
    &[&encode_pst0_table(
      3,
      10_000,
      &[(1, 10_000, 0, 10_000, &[]), (2, 10_000, 0, 25, &[])],
    )],
  )?;
  stats.decode_sys_stats(
    TableId::new(4),
    None,
    &[&encode_pst0_table(4, 25, &[(1, 25, 0, 25, &[])])],
  )?;
  stats.decode_sys_stats(
    TableId::new(5),
    None,
    &[&encode_pst0_table(5, 1_500_000, &[(1, 1_500_000, 0, 1_500_000, &[])])],
  )?;
  stats.decode_sys_stats(
    TableId::new(6),
    None,
    &[&encode_pst0_table(
      6,
      6_001_215,
      &[
        (1, 6_001_215, 0, 200_000, &[]),
        (2, 6_001_215, 0, 10_000, &[]),
        (3, 6_001_215, 0, 1_500_000, &[]),
      ],
    )],
  )?;

  let report = OptimizerPipeline::reorder_join(&mut plan, &stats);
  assert!(report.changed);
  assert!(!has_cross_join(&plan, plan.root), "transitive closure must eliminate cross joins");
  let mut tree_order = Vec::new();
  collect_table_set(&plan, plan.root, &mut tree_order);
  assert!(
    has_join_subset(&plan, plan.root, &[1, 2]),
    "part(1) must join partsupp(2) before lineitem(6), got order {tree_order:?}"
  );
  assert!(
    has_join_subset(&plan, plan.root, &[1, 2, 3, 4]),
    "dimension chain (part, partsupp, supplier, nation) must join before lineitem(6), got order {tree_order:?}"
  );

  let cost_li =
    OptimizerPipeline::estimate_cost(&plan.as_ref(), plan.root, &stats, Some(&report.join_kind_li));
  let mut stack = vec![plan.root];
  while let Some(id) = stack.pop() {
    match plan.node(id) {
      Some(PlanNode::Join(join)) => {
        if let (Some(left_c), Some(right_c)) = (cost_li.get(&join.left), cost_li.get(&join.right)) {
          assert!(
            right_c.row_cnt <= left_c.row_cnt,
            "build side (right={}) must not exceed probe side (left={})",
            right_c.row_cnt,
            left_c.row_cnt
          );
        }
        stack.push(join.left);
        stack.push(join.right);
      }
      Some(PlanNode::Filter { input, .. } | PlanNode::Project { input, .. }) => {
        stack.push(*input);
      }
      _ => {}
    }
  }
  Ok(())
}

#[test]
fn join_edge_eq_mask_deduplicates_redundant_selectivity() -> TestResult {
  // Mimic Q9: P(1k) - PS(800k) - L(6M) with composite (PS, L) covering both
  // equivalence classes (0b11) and single-class (P, L) (0b01).
  let rel_li = [
    RelStat::new(1_000.0, 1_000, false),
    RelStat::new(800_000.0, 800_000, false),
    RelStat::new(6_001_215.0, 200_000, false),
  ];
  let mut e_p_ps = JoinEdge::new(0, 1, 1.0 / 200_000.0, true);
  e_p_ps.eq_mask = 0b01;
  let mut e_p_l = JoinEdge::new(0, 2, 1.0 / 200_000.0, true);
  e_p_l.eq_mask = 0b01;
  let mut e_ps_l = JoinEdge::new_multi(1, 2, 1.0 / 800_000.0, SqlType::Int8, 2);
  e_ps_l.eq_mask = 0b11;
  let plan = reorder(&rel_li, &[e_p_ps, e_p_l, e_ps_l]).ok_or("missing join plan")?;
  // Expected: 4_000 * 6_001_215 / 800_000 = 30_006.075 (not collapsed to 1.0).
  assert!(
    (plan.row_cnt - 30_006.075).abs() < 1.0,
    "redundant eq_mask edge must not collapse row_cnt, got {}",
    plan.row_cnt
  );
  Ok(())
}
