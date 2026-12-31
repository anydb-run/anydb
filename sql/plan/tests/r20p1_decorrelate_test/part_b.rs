use anydb_base::{ColId, TableId};
use anydb_catalog::TableMeta;
use anydb_expr::{BinaryOp, EvalPolicy, ExprNode};
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, ExprTy, JoinNode, NoStatsCatalog, PlanIr, PlanNode, ProjectItem,
  Slot, StmtKind, SubqueryKind, SubqueryRef,
  opt::{OptimizerPipeline, index_merge::TableMetaLookup},
};
use anydb_spi_type::SqlType;
use anydb_sql_ir::JoinKind;

use super::{TestResult, push_eq, push_exists_slot, push_outer_ref, push_scan, ty};

#[test]
fn q4_and_q21_push_where_predicates_below_semi_and_anti_semi_joins() -> TestResult {
  struct NoLookup;
  impl TableMetaLookup for NoLookup {
    fn table_meta(&self, _id: TableId) -> Option<&TableMeta> {
      None
    }
  }

  // Q4 shape: Filter(o_orderdate >= 100 AND EXISTS(lineitem)) -> Scan(orders)
  let mut q4 = PlanIr::new();
  let orders = push_scan(&mut q4, 1, &[1, 2], None)?;
  let o_date = q4.push_expr(ExprNode::Column(1), ty(SqlType::Int4, false))?;
  let c100 = q4.push_expr(ExprNode::Int4(100), ty(SqlType::Int4, false))?;
  let date_pred = q4.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Ge,
      left: o_date,
      right: c100,
    },
    ty(SqlType::Bool, false),
  )?;
  let li = push_scan(&mut q4, 2, &[1, 2, 3], None)?;
  let l_key = q4.push_expr(ExprNode::Column(0), ty(SqlType::Int8, false))?;
  let outer_okey = push_outer_ref(&mut q4, 1, 0, SqlType::Int8)?;
  let eq_ok = q4.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: l_key,
      right: outer_okey,
    },
    ty(SqlType::Bool, false),
  )?;
  let li_filter = q4.push_node(PlanNode::Filter {
    input: li,
    pred: eq_ok,
  })?;
  let exists_slot = q4.push_slot(Slot::Subquery(SubqueryRef {
    plan: li_filter,
    kind: SubqueryKind::Exists,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }))?;
  let exists_expr = q4.push_expr(ExprNode::Param(exists_slot), ty(SqlType::Bool, false))?;
  let q4_and = q4.push_expr(
    ExprNode::And(date_pred, exists_expr),
    ty(SqlType::Bool, false),
  )?;
  let q4_root = q4.push_node(PlanNode::Filter {
    input: orders,
    pred: q4_and,
  })?;
  q4.root = q4_root;
  q4.stmt_kind = StmtKind::Select;

  let _ =
    OptimizerPipeline::optimize_full(&mut q4, EvalPolicy::PG, &NoStatsCatalog, None::<&NoLookup>);
  let Some(PlanNode::Join(semi)) = q4.node(q4.root) else {
    return Err("expected SemiJoin at Q4 root without leftover Filter above".into());
  };
  assert_eq!(semi.kind, JoinKind::Semi);
  assert!(
    matches!(q4.node(semi.left), Some(PlanNode::Filter { .. })),
    "o_orderdate filter must be pushed below SemiJoin onto orders scan"
  );

  // Q21 shape: Filter(s_suppkey=l1.l_suppkey AND n_name='SA' AND EXISTS(l2) AND NOT EXISTS(l3))
  //            -> CrossJoin(CrossJoin(supplier, nation), lineitem)
  let mut q21 = PlanIr::new();
  let supp = push_scan(&mut q21, 10, &[1, 2], None)?;
  let nat = push_scan(&mut q21, 11, &[1, 2], None)?;
  let sn = q21.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Cross,
    left: supp,
    right: nat,
    on: None,
  }))?;
  let l1 = push_scan(&mut q21, 12, &[1, 2], None)?;
  let base_join = q21.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Cross,
    left: sn,
    right: l1,
    on: None,
  }))?;
  let s_key = q21.push_expr(ExprNode::Column(0), ty(SqlType::Int8, false))?;
  let s_nkey = q21.push_expr(ExprNode::Column(1), ty(SqlType::Int8, false))?;
  let n_key = q21.push_expr(ExprNode::Column(2), ty(SqlType::Int8, false))?;
  let n_name = q21.push_expr(ExprNode::Column(3), ty(SqlType::Text, false))?;
  let l1_okey = q21.push_expr(ExprNode::Column(4), ty(SqlType::Int8, false))?;
  let l1_skey = q21.push_expr(ExprNode::Column(5), ty(SqlType::Int8, false))?;
  let eq_sn = q21.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: s_nkey,
      right: n_key,
    },
    ty(SqlType::Bool, false),
  )?;
  let eq_sl = q21.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: s_key,
      right: l1_skey,
    },
    ty(SqlType::Bool, false),
  )?;
  let sa = q21.push_expr(ExprNode::Text("SAUDI ARABIA"), ty(SqlType::Text, false))?;
  let n_name_bp = q21.push_expr(
    ExprNode::Cast {
      arg: n_name,
      to: SqlType::Bpchar,
      type_mod: 29,
    },
    ty(SqlType::Bpchar, false),
  )?;
  let eq_n = q21.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: n_name_bp,
      right: sa,
    },
    ty(SqlType::Bool, false),
  )?;
  let l2 = push_scan(&mut q21, 12, &[1, 2], None)?;
  let l2_ok = q21.push_expr(ExprNode::Column(0), ty(SqlType::Int8, false))?;
  let l2_sk = q21.push_expr(ExprNode::Column(1), ty(SqlType::Int8, false))?;
  let o_ok1 = push_outer_ref(&mut q21, 1, 4, SqlType::Int8)?;
  let o_sk1 = push_outer_ref(&mut q21, 1, 5, SqlType::Int8)?;
  let p2a = q21.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: l2_ok,
      right: o_ok1,
    },
    ty(SqlType::Bool, false),
  )?;
  let p2b = q21.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Ne,
      left: l2_sk,
      right: o_sk1,
    },
    ty(SqlType::Bool, false),
  )?;
  let p2 = q21.push_expr(ExprNode::And(p2a, p2b), ty(SqlType::Bool, false))?;
  let l2_f = q21.push_node(PlanNode::Filter {
    input: l2,
    pred: p2,
  })?;
  let ex_slot = q21.push_slot(Slot::Subquery(SubqueryRef {
    plan: l2_f,
    kind: SubqueryKind::Exists,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }))?;
  let ex_expr = q21.push_expr(ExprNode::Param(ex_slot), ty(SqlType::Bool, false))?;

  let l3 = push_scan(&mut q21, 12, &[1, 2], None)?;
  let l3_ok = q21.push_expr(ExprNode::Column(0), ty(SqlType::Int8, false))?;
  let l3_sk = q21.push_expr(ExprNode::Column(1), ty(SqlType::Int8, false))?;
  let o_ok2 = push_outer_ref(&mut q21, 1, 4, SqlType::Int8)?;
  let o_sk2 = push_outer_ref(&mut q21, 1, 5, SqlType::Int8)?;
  let p3a = q21.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: l3_ok,
      right: o_ok2,
    },
    ty(SqlType::Bool, false),
  )?;
  let p3b = q21.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Ne,
      left: l3_sk,
      right: o_sk2,
    },
    ty(SqlType::Bool, false),
  )?;
  let p3 = q21.push_expr(ExprNode::And(p3a, p3b), ty(SqlType::Bool, false))?;
  let l3_f = q21.push_node(PlanNode::Filter {
    input: l3,
    pred: p3,
  })?;
  let nex_slot = q21.push_slot(Slot::Subquery(SubqueryRef {
    plan: l3_f,
    kind: SubqueryKind::Exists,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }))?;
  let nex_param = q21.push_expr(ExprNode::Param(nex_slot), ty(SqlType::Bool, false))?;
  let nex_expr = q21.push_expr(ExprNode::Not(nex_param), ty(SqlType::Bool, false))?;

  let _ = l1_okey;
  let a1 = q21.push_expr(ExprNode::And(eq_sn, eq_sl), ty(SqlType::Bool, false))?;
  let a2 = q21.push_expr(ExprNode::And(a1, eq_n), ty(SqlType::Bool, false))?;
  let a3 = q21.push_expr(ExprNode::And(a2, ex_expr), ty(SqlType::Bool, false))?;
  let a4 = q21.push_expr(ExprNode::And(a3, nex_expr), ty(SqlType::Bool, false))?;
  let q21_root = q21.push_node(PlanNode::Filter {
    input: base_join,
    pred: a4,
  })?;
  q21.root = q21_root;
  q21.stmt_kind = StmtKind::Select;

  let _ =
    OptimizerPipeline::optimize_full(&mut q21, EvalPolicy::PG, &NoStatsCatalog, None::<&NoLookup>);
  let Some(PlanNode::Join(anti)) = q21.node(q21.root) else {
    return Err("expected AntiSemiJoin at Q21 root without leftover Filter above".into());
  };
  assert_eq!(anti.kind, JoinKind::AntiSemi);
  let Some(PlanNode::Join(semi)) = q21.node(anti.left) else {
    return Err("expected SemiJoin directly below AntiSemiJoin".into());
  };
  assert_eq!(semi.kind, JoinKind::Semi);
  // Ensure the pushed predicates eliminated Cartesian cross joins below SemiJoin.
  let mut has_cross = false;
  let mut stack = vec![semi.left];
  while let Some(id) = stack.pop() {
    match q21.node(id) {
      Some(PlanNode::Join(j)) => {
        if j.kind == JoinKind::Cross {
          has_cross = true;
        }
        stack.push(j.left);
        stack.push(j.right);
      }
      Some(PlanNode::Filter { input, .. }) => stack.push(*input),
      _ => {}
    }
  }
  assert!(
    !has_cross,
    "Q21 join predicates must eliminate CrossJoin below SemiJoin"
  );
  Ok(())
}

#[test]
fn decorrelated_scalar_agg_retires_subquery_slot_before_narrow_prune() -> TestResult {
  struct NoLookup;
  impl TableMetaLookup for NoLookup {
    fn table_meta(&self, _id: TableId) -> Option<&TableMeta> {
      None
    }
  }

  let mut plan = PlanIr::new();
  let cust = push_scan(&mut plan, 1, &[1, 2], None)?;
  let ord = push_scan(&mut plan, 2, &[1, 2, 3, 4], None)?;
  let ord_line = push_scan(&mut plan, 3, &[1, 2, 3, 4, 5], None)?;
  let inner_join = plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Inner,
    left: ord,
    right: ord_line,
    on: None,
  }))?;
  let o_w = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int4, false))?;
  let o_d = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int4, false))?;
  let o_id = plan.push_expr(ExprNode::Column(2), ty(SqlType::Int4, false))?;
  let o_cid = plan.push_expr(ExprNode::Column(3), ty(SqlType::Int4, false))?;
  let ol_w = plan.push_expr(ExprNode::Column(4), ty(SqlType::Int4, false))?;
  let ol_d = plan.push_expr(ExprNode::Column(5), ty(SqlType::Int4, false))?;
  let ol_oid = plan.push_expr(ExprNode::Column(6), ty(SqlType::Int4, false))?;
  let ol_amt = plan.push_expr(ExprNode::Column(7), ty(SqlType::Int4, false))?;
  let ol_deliv = plan.push_expr(ExprNode::Column(8), ty(SqlType::Bool, false))?;

  let eq_w = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ol_w,
      right: o_w,
    },
    ty(SqlType::Bool, false),
  )?;
  let eq_d = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ol_d,
      right: o_d,
    },
    ty(SqlType::Bool, false),
  )?;
  let eq_o = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ol_oid,
      right: o_id,
    },
    ty(SqlType::Bool, false),
  )?;
  let t_bool = plan.push_expr(ExprNode::Bool(true), ty(SqlType::Bool, false))?;
  let eq_deliv = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ol_deliv,
      right: t_bool,
    },
    ty(SqlType::Bool, false),
  )?;
  let c1 = plan.push_expr(ExprNode::Int4(1), ty(SqlType::Int4, false))?;
  let eq_ow = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: o_w,
      right: c1,
    },
    ty(SqlType::Bool, false),
  )?;
  let outer_d = push_outer_ref(&mut plan, 1, 0, SqlType::Int4)?;
  let outer_c = push_outer_ref(&mut plan, 1, 1, SqlType::Int4)?;
  let corr_d = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: o_d,
      right: outer_d,
    },
    ty(SqlType::Bool, false),
  )?;
  let corr_c = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: o_cid,
      right: outer_c,
    },
    ty(SqlType::Bool, false),
  )?;

  let mut pred = plan.push_expr(ExprNode::And(eq_w, eq_d), ty(SqlType::Bool, false))?;
  for next in [eq_o, eq_deliv, eq_ow, corr_d, corr_c] {
    pred = plan.push_expr(ExprNode::And(pred, next), ty(SqlType::Bool, false))?;
  }
  let inner_filter = plan.push_node(PlanNode::Filter {
    input: inner_join,
    pred,
  })?;
  let sum_idx = plan.push_agg_item(AggItem {
    func: AggFunc::Sum,
    arg: Some(ol_amt),
    delim: None,
    distinct: false,
    filter: None,
    order_li: 0..0,
    within_group_dir: None,
  })?;
  let agg_ref_start = plan.agg_ref_li.len() as u32;
  plan.agg_ref_li.push(sum_idx);
  let agg_ref_end = plan.agg_ref_li.len() as u32;
  let sub_agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: inner_filter,
    group_li: 0..0,
    agg_li: agg_ref_start..agg_ref_end,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: sub_agg,
    kind: SubqueryKind::Scalar,
    left_li: 0..0,
    elem_ty: SqlType::Int8,
  }))?;
  let sub_expr = plan.push_expr(ExprNode::Param(sub_slot), ty(SqlType::Int8, true))?;
  let c_col = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int4, false))?;
  let item_start = plan.mark_project_item() as u32;
  plan.push_project_item(ProjectItem {
    expr: c_col,
    name_id: 0,
  })?;
  plan.push_project_item(ProjectItem {
    expr: sub_expr,
    name_id: 0,
  })?;
  let item_end = plan.project_item_li.len() as u32;
  let proj = plan.push_node(PlanNode::Project {
    input: cust,
    item_li: item_start..item_end,
  })?;
  plan.root = proj;
  plan.stmt_kind = StmtKind::Select;

  let _ = OptimizerPipeline::optimize_full(
    &mut plan,
    EvalPolicy::PG,
    &NoStatsCatalog,
    None::<&NoLookup>,
  );
  let lookup = |_tid: TableId, col: ColId| -> Option<ExprTy> {
    Some(ty(
      if col.get() == 5 {
        SqlType::Bool
      } else {
        SqlType::Int4
      },
      false,
    ))
  };
  use anydb_plan::opt::prune_columns_narrow_filters;
  let _ = prune_columns_narrow_filters(&mut plan, &lookup);

  assert!(
    plan.slot_li.iter().all(|s| !matches!(s, Slot::Subquery(_))),
    "decorrelated subquery slot must be retired"
  );
  // Both ord_line columns referenced by the aggregate (ol_amount=ColId(4)) and filter (ol_delivered=ColId(5)) must survive.
  let ord_line_scan = plan
    .node_li
    .iter()
    .find_map(|n| match n {
      PlanNode::Scan(s) if s.table_id == TableId::new(3) => Some(s),
      _ => None,
    })
    .ok_or("missing ord_line scan")?;
  let kept_cols =
    &plan.col_ref_li[ord_line_scan.col_li.start as usize..ord_line_scan.col_li.end as usize];
  assert!(
    kept_cols.contains(&ColId::new(4)),
    "ol_amount (ColId 4) was mistakenly pruned from ord_line: {kept_cols:?}"
  );
  assert!(
    kept_cols.contains(&ColId::new(5)),
    "ol_delivered (ColId 5) was mistakenly pruned from ord_line: {kept_cols:?}"
  );
  Ok(())
}

#[test]
fn exists_projection_cast_requires_lossless_widening() -> TestResult {
  // Casting text to int4 can raise on a matched row and must not be dropped.
  let mut plan = PlanIr::new();
  let outer = push_scan(&mut plan, 1, &[1, 2], None)?;
  let inner_key = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
  let outer_ref = push_outer_ref(&mut plan, 1, 0, SqlType::Int8)?;
  let corr = push_eq(&mut plan, inner_key, outer_ref)?;
  let inner = push_scan(&mut plan, 2, &[1, 2], Some(corr))?;
  let bad = plan.push_expr(ExprNode::Text("bad"), ty(SqlType::Text, false))?;
  let cast = plan.push_expr(
    ExprNode::Cast {
      arg: bad,
      to: SqlType::Int4,
      type_mod: -1,
    },
    ty(SqlType::Int4, true),
  )?;
  let item = plan.push_project_item(ProjectItem {
    expr: cast,
    name_id: 0,
  })?;
  let proj = plan.push_node(PlanNode::Project {
    input: inner,
    item_li: item..item + 1,
  })?;
  let exists = push_exists_slot(&mut plan, proj)?;
  let root = plan.push_node(PlanNode::Filter {
    input: outer,
    pred: exists,
  })?;
  let mut plan = plan.with_root(root);
  assert!(
    !OptimizerPipeline::decorrelate(&mut plan),
    "EXISTS projection with throwing text->int4 cast must not decorrelate"
  );
  assert!(matches!(
    plan.node(plan.root()),
    Some(PlanNode::Filter { .. })
  ));
  assert!(
    plan
      .slot_li
      .iter()
      .any(|slot| matches!(slot, Slot::Subquery(_)))
  );

  // A lossless widening cast in the projection still decorrelates.
  let mut widen = PlanIr::new();
  let outer = push_scan(&mut widen, 1, &[1, 2], None)?;
  let inner_key = widen.push_expr(ExprNode::Column(1), ty(SqlType::Int8, true))?;
  let outer_ref = push_outer_ref(&mut widen, 1, 0, SqlType::Int8)?;
  let corr = push_eq(&mut widen, inner_key, outer_ref)?;
  let inner = push_scan(&mut widen, 2, &[1, 2], Some(corr))?;
  let narrow = widen.push_expr(ExprNode::Column(0), ty(SqlType::Int4, true))?;
  let cast = widen.push_expr(
    ExprNode::Cast {
      arg: narrow,
      to: SqlType::Int8,
      type_mod: -1,
    },
    ty(SqlType::Int8, true),
  )?;
  let item = widen.push_project_item(ProjectItem {
    expr: cast,
    name_id: 0,
  })?;
  let proj = widen.push_node(PlanNode::Project {
    input: inner,
    item_li: item..item + 1,
  })?;
  let exists = push_exists_slot(&mut widen, proj)?;
  let root = widen.push_node(PlanNode::Filter {
    input: outer,
    pred: exists,
  })?;
  let mut widen = widen.with_root(root);
  assert!(OptimizerPipeline::decorrelate(&mut widen));
  let PlanNode::Join(join) = widen.node(widen.root()).ok_or("missing root")? else {
    return Err("expected SemiJoin for lossless widening projection".into());
  };
  assert_eq!(join.kind, JoinKind::Semi);
  Ok(())
}
