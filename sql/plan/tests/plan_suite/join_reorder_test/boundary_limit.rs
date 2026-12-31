//! Boundary, LIKE selectivity, LIMIT cardinality, and nested join reorder tests.

use super::*;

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
  stats.insert_sample(
    TableId::new(1),
    None,
    TableSample::decode(&encode_table(1, 10, &[(1, 10, 0, 10, &[])])?)?,
  )?;
  stats.insert_sample(
    TableId::new(2),
    None,
    TableSample::decode(&encode_table(2, 1_000, &[(1, 1_000, 0, 1_000, &[])])?)?,
  )?;
  stats.insert_sample(
    TableId::new(3),
    None,
    TableSample::decode(&encode_table(3, 5, &[(1, 5, 0, 5, &[])])?)?,
  )?;
  stats.insert_sample(
    TableId::new(4),
    None,
    TableSample::decode(&encode_table(4, 2_000, &[(1, 2_000, 0, 2_000, &[])])?)?,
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
  stats.insert_sample(
    TableId::new(1),
    None,
    TableSample::decode(&encode_table(
      101,
      200_000,
      &[(1, 200_000, 0, 200_000, &[]), (2, 200_000, 0, 1_500, &[])],
    )?)?,
  )?;
  stats.insert_sample(
    TableId::new(2),
    None,
    TableSample::decode(&encode_table(
      102,
      800_000,
      &[
        (1, 800_000, 0, 200_000, &[]),
        (2, 800_000, 0, 10_000, &[]),
        (3, 800_000, 0, 800_000, &[]),
      ],
    )?)?,
  )?;
  stats.insert_sample(
    TableId::new(3),
    None,
    TableSample::decode(&encode_table(
      103,
      6_000_000,
      &[
        (1, 6_000_000, 0, 200_000, &[]),
        (2, 6_000_000, 0, 10_000, &[]),
        (3, 6_000_000, 0, 50, &[]),
      ],
    )?)?,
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
  stats.insert_sample(
    TableId::new(1),
    None,
    TableSample::decode(&encode_table(1, 5_000, &[(1, 5_000, 0, 5_000, &[])])?)?,
  )?;
  stats.insert_sample(
    TableId::new(2),
    None,
    TableSample::decode(&encode_table(2, 100_000, &[(1, 100_000, 0, 100_000, &[])])?)?,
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
  stats.insert_sample(
    TableId::new(1),
    None,
    TableSample::decode(&encode_table(1, 100_000, &[(1, 100_000, 0, 10, &[])])?)?,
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
  let lateral = plan.push_node(PlanNode::Lateral { input: b, depth: 1 })?;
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
