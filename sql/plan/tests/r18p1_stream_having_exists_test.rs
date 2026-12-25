//! r18p1 planner tests: `StreamAgg` prefix-order detection, `HAVING`
//! `PartialAgg` pushdown, and `EXISTS` `PartialAgg` specification analysis.

use std::error;

use anydb_base::{ColId, SqlType, TierPolicy};
use anydb_expr::{BinaryOp, CollationHint, ColumnHint, ExprId, ExprNode};
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, ExprTy, PlanId, PlanIr, PlanNode, ProjectItem, ScanNode,
  ir::{ScanOrder, ScanOrderKey},
  opt::{
    ExistsPartialAggKind, LocalExec, PushdownPlan, PushdownSplitter, ScanPushdown, SplitterCtx,
    analyze_exists_partial_agg,
    order::{order_satisfies_group, resolve_group_order},
  },
};
use anydb_sql_dialect::PgDialect;
use anydb_sql_ir::{NullOrder, SortDir};

type TestResult = Result<(), Box<dyn error::Error>>;

fn ty(sql_type: SqlType) -> ExprTy {
  ExprTy {
    sql_type,
    nullable: true,
  }
}

fn scan_order(col_id_li: &[u32], dir: SortDir) -> ScanOrder {
  ScanOrder {
    key_li: col_id_li
      .iter()
      .map(|&col| ScanOrderKey {
        col_id: ColId::new(col),
        dir,
        null_order: if dir == SortDir::Desc {
          NullOrder::Last
        } else {
          NullOrder::First
        },
        nullable: false,
      })
      .collect(),
  }
}

fn push_scan(
  plan: &mut PlanIr,
  col_cnt: u32,
  key_slot: Option<u32>,
  filter: Option<ExprId>,
  order_li: Vec<ScanOrder>,
) -> Result<PlanId, Box<dyn error::Error>> {
  let start = u32::try_from(plan.col_ref_li.len())?;
  for id in 1..=col_cnt {
    plan.col_ref_li.push(ColId::new(id));
  }
  let end = u32::try_from(plan.col_ref_li.len())?;
  Ok(plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: anydb_base::TableId::new(1),
    schema_sig: 0,
    col_li: start..end,
    key_slot,
    sys_col_li: Vec::new(),
    filter,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li,
  })))?)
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

fn split_with(
  plan: &PlanIr,
  col_hint_li: Vec<ColumnHint>,
) -> Result<PushdownPlan, Box<dyn error::Error>> {
  let ctx = SplitterCtx {
    col_hint_li,
    ..SplitterCtx::default()
  };
  Ok(PushdownSplitter::<PgDialect>::new(plan.as_ref(), ctx).split(plan.root)?)
}

type PartialAggView<'a> = (&'a [ExprId], &'a [u32], bool);

fn partial_agg_of(split: &PushdownPlan) -> Option<PartialAggView<'_>> {
  split.exec_li.iter().find_map(|exec| match exec {
    ScanPushdown::PartialAgg {
      group_by_li,
      agg_li,
      streamed,
    } => Some((group_by_li.as_slice(), agg_li.as_slice(), *streamed)),
    _ => None,
  })
}

#[test]
fn q18_having_filter_allows_partial_agg_and_keeps_having_local() -> TestResult {
  // lineitem(l_orderkey int8, l_linenumber int4, l_quantity numeric(15,2))
  // WHERE l_linenumber > 0
  // GROUP BY l_orderkey
  // HAVING sum(l_quantity) > 300
  let mut plan = PlanIr::new();
  let l_orderkey = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
  let l_linenumber = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int4))?;
  let l_quantity = plan.push_expr(ExprNode::Column(2), ty(SqlType::Numeric))?;
  let zero = plan.push_expr(ExprNode::Int4(0), ty(SqlType::Int4))?;
  let where_pred = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: l_linenumber,
      right: zero,
    },
    ty(SqlType::Bool),
  )?;
  let scan = push_scan(
    &mut plan,
    3,
    Some(0),
    Some(where_pred),
    vec![scan_order(&[1, 2], SortDir::Asc)],
  )?;
  let g0 = plan.push_expr_ref(l_orderkey)?;
  let a0 = push_agg_item(&mut plan, AggFunc::Sum, Some(l_quantity))?;
  let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: scan,
    group_li: g0..g0 + 1,
    agg_li: a0..a0 + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  // Binder places HAVING as a Filter directly above Aggregate.
  let sum_col = plan.push_expr(ExprNode::Column(1), ty(SqlType::Numeric))?;
  let thresh = plan.push_expr(ExprNode::Int8(300), ty(SqlType::Int8))?;
  let having_pred = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: sum_col,
      right: thresh,
    },
    ty(SqlType::Bool),
  )?;
  let having = plan.push_node(PlanNode::Filter {
    input: agg,
    pred: having_pred,
  })?;
  let proj_item = plan.push_project_item(ProjectItem {
    expr: l_orderkey,
    name_id: 0,
  })?;
  let proj = plan.push_node(PlanNode::Project {
    input: having,
    item_li: proj_item..proj_item + 1,
  })?;
  let plan = plan.with_root(proj);

  let split = split_with(
    &plan,
    vec![
      ColumnHint::new(SqlType::Int8),
      ColumnHint::new(SqlType::Int4),
      ColumnHint {
        numeric_prec: Some(15),
        numeric_scale: Some(2),
        ..ColumnHint::new(SqlType::Numeric)
      },
    ],
  )?;

  let (group_by_li, agg_li, streamed) = partial_agg_of(&split).ok_or("expected PartialAgg")?;
  assert_eq!(group_by_li, &[l_orderkey]);
  assert_eq!(agg_li, &[a0]);
  assert!(
    streamed,
    "PK prefix (l_orderkey) on declared ASC scan must stream"
  );

  // WHERE predicate pushed into Selection; HAVING stays in LocalFilter.
  let pushed_sel: Vec<ExprId> = split
    .exec_li
    .iter()
    .filter_map(|op| match op {
      ScanPushdown::Selection { pred_li } => Some(pred_li.clone()),
      _ => None,
    })
    .flatten()
    .collect();
  assert_eq!(pushed_sel, vec![where_pred]);
  let local_preds: Vec<ExprId> = split
    .local_li
    .iter()
    .filter_map(|op| match op {
      LocalExec::LocalFilter { pred_li } => Some(pred_li.clone()),
      _ => None,
    })
    .flatten()
    .collect();
  assert_eq!(local_preds, vec![having_pred]);
  assert!(split.has_local(|op| matches!(op, LocalExec::FinalAgg)));
  assert!(
    !split.has_exec(|op| matches!(op, ScanPushdown::Limit { .. } | ScanPushdown::TopN { .. }))
  );
  Ok(())
}

#[test]
fn partial_agg_streamed_strictly_requires_proven_prefix_order() -> TestResult {
  let hints = vec![
    ColumnHint::new(SqlType::Int8),
    ColumnHint::new(SqlType::Int4),
    ColumnHint::new(SqlType::Int8),
    ColumnHint::new(SqlType::Float8),
  ];

  let check_streamed = |order_li: Vec<ScanOrder>,
                        group_slot: u32,
                        eq_slot0: bool|
   -> Result<bool, Box<dyn error::Error>> {
    let mut plan = PlanIr::new();
    let filter = if eq_slot0 {
      let c0 = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
      let lit = plan.push_expr(ExprNode::Int8(42), ty(SqlType::Int8))?;
      Some(plan.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Eq,
          left: c0,
          right: lit,
        },
        ty(SqlType::Bool),
      )?)
    } else {
      None
    };
    let scan = push_scan(&mut plan, 4, Some(0), filter, order_li)?;
    let g_ty = hints[group_slot as usize].kind;
    let g_expr = plan.push_expr(ExprNode::Column(group_slot), ty(g_ty))?;
    let g0 = plan.push_expr_ref(g_expr)?;
    let a0 = push_agg_item(&mut plan, AggFunc::Count, None)?;
    let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
      input: scan,
      group_li: g0..g0 + 1,
      agg_li: a0..a0 + 1,
      having: None,
      grouping_set_li: Vec::new(),
    })))?;
    let plan = plan.with_root(agg);
    let split = split_with(&plan, hints.clone())?;
    Ok(partial_agg_of(&split).is_some_and(|(_, _, streamed)| streamed))
  };

  // Undeclared order must never guess.
  assert!(!check_streamed(Vec::new(), 0, false)?);
  // Leading PK column streams.
  assert!(check_streamed(
    vec![scan_order(&[1, 2], SortDir::Asc)],
    0,
    false
  )?);
  // Non-leading PK column without equality fix must not stream.
  assert!(!check_streamed(
    vec![scan_order(&[1, 2], SortDir::Asc)],
    1,
    false
  )?);
  // Leading column fixed by equality lets the second PK column stream.
  assert!(check_streamed(
    vec![scan_order(&[1, 2], SortDir::Asc)],
    1,
    true
  )?);
  // Unrelated column must not stream.
  assert!(!check_streamed(
    vec![scan_order(&[1, 2], SortDir::Asc)],
    2,
    false
  )?);
  // Mismatched scan direction (only DESC order declared while TableScan is ASC).
  assert!(!check_streamed(
    vec![scan_order(&[1, 2], SortDir::Desc)],
    0,
    false
  )?);
  Ok(())
}

#[test]
fn group_order_contract_handles_permutations_and_rejects_gaps() -> TestResult {
  let asc = scan_order(&[1, 2, 3], SortDir::Asc);
  let desc = scan_order(&[1, 2, 3], SortDir::Desc);
  assert!(order_satisfies_group(&asc, &[ColId::new(1)], &[]));
  assert!(order_satisfies_group(
    &asc,
    &[ColId::new(2), ColId::new(1)],
    &[]
  ));
  assert!(order_satisfies_group(
    &desc,
    &[ColId::new(2), ColId::new(1)],
    &[]
  ));
  assert!(order_satisfies_group(
    &asc,
    &[ColId::new(2)],
    &[ColId::new(1)]
  ));
  assert!(!order_satisfies_group(&asc, &[ColId::new(2)], &[]));
  assert!(!order_satisfies_group(
    &asc,
    &[ColId::new(1), ColId::new(3)],
    &[]
  ));
  assert!(!order_satisfies_group(
    &ScanOrder { key_li: Vec::new() },
    &[ColId::new(1)],
    &[]
  ));
  assert!(order_satisfies_group(
    &ScanOrder { key_li: Vec::new() },
    &[],
    &[]
  ));

  // Mixed per-column directions still group every prefix contiguously.
  let mixed = ScanOrder {
    key_li: vec![
      ScanOrderKey {
        col_id: ColId::new(1),
        dir: SortDir::Asc,
        null_order: NullOrder::First,
        nullable: false,
      },
      ScanOrderKey {
        col_id: ColId::new(2),
        dir: SortDir::Desc,
        null_order: NullOrder::Last,
        nullable: false,
      },
    ],
  };
  assert!(order_satisfies_group(
    &mixed,
    &[ColId::new(1), ColId::new(2)],
    &[]
  ));

  // resolve_group_order crosses Project and Filter cleanly.
  let mut plan = PlanIr::new();
  let scan = push_scan(&mut plan, 2, Some(0), None, vec![asc.clone()])?;
  let c0 = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
  let c1 = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int4))?;
  let p0 = plan.push_project_item(ProjectItem {
    expr: c1,
    name_id: 0,
  })?;
  let _p1 = plan.push_project_item(ProjectItem {
    expr: c0,
    name_id: 0,
  })?;
  let proj = plan.push_node(PlanNode::Project {
    input: scan,
    item_li: p0..p0 + 2,
  })?;
  let out_c1 = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8))?;
  let contract =
    resolve_group_order(&plan.as_ref(), proj, &[out_c1]).ok_or("expected GroupOrderContract")?;
  assert_eq!(contract.leaf(), scan);
  assert!(contract.accepts(&asc));
  assert!(contract.accepts(&desc));
  assert!(!contract.accepts(&scan_order(&[2, 1], SortDir::Asc)));
  Ok(())
}

#[test]
fn exists_partial_agg_analysis_covers_q4_q21_and_guards() -> TestResult {
  let mut plan = PlanIr::new();
  let scan = push_scan(&mut plan, 4, Some(0), None, Vec::new())?;
  let hints = vec![
    ColumnHint::new(SqlType::Int8),
    ColumnHint::new(SqlType::Int4),
    ColumnHint::new(SqlType::Float8),
    ColumnHint {
      collation: CollationHint::Locale,
      ..ColumnHint::new(SqlType::Text)
    },
  ];

  // Q4 shape: residual-free EXISTS -> Dedupe on l_orderkey.
  let dedupe = analyze_exists_partial_agg(&plan.as_ref(), scan, &[0], None, &hints)
    .ok_or("expected Dedupe spec")?;
  assert_eq!(dedupe.kind, ExistsPartialAggKind::Dedupe);
  assert_eq!(dedupe.key_col_li, vec![ColId::new(1)]);
  assert_eq!(dedupe.val_slot, None);

  // Q21 shape: l_suppkey <> l1.l_suppkey -> MinMax on (l_orderkey, l_suppkey).
  let minmax =
    analyze_exists_partial_agg(&plan.as_ref(), scan, &[0], Some((1, SqlType::Int4)), &hints)
      .ok_or("expected MinMax spec")?;
  assert_eq!(minmax.kind, ExistsPartialAggKind::MinMax);
  assert_eq!(minmax.key_col_li, vec![ColId::new(1)]);
  assert_eq!(minmax.val_col, Some(ColId::new(2)));
  assert_eq!(minmax.val_ty, Some(SqlType::Int4));

  // Rejected shapes: float key, float val, locale text, empty key, out-of-range slot, RLS scan.
  assert!(analyze_exists_partial_agg(&plan.as_ref(), scan, &[2], None, &hints).is_none());
  assert!(analyze_exists_partial_agg(&plan.as_ref(), scan, &[3], None, &hints).is_none());
  assert!(
    analyze_exists_partial_agg(
      &plan.as_ref(),
      scan,
      &[0],
      Some((2, SqlType::Float8)),
      &hints
    )
    .is_none()
  );
  assert!(
    analyze_exists_partial_agg(&plan.as_ref(), scan, &[0], Some((3, SqlType::Text)), &hints)
      .is_none()
  );
  assert!(analyze_exists_partial_agg(&plan.as_ref(), scan, &[], None, &hints).is_none());
  assert!(analyze_exists_partial_agg(&plan.as_ref(), scan, &[9], None, &hints).is_none());

  let mut rls_plan = plan;
  rls_plan.mark_rls_scan(scan);
  assert!(analyze_exists_partial_agg(&rls_plan.as_ref(), scan, &[0], None, &hints).is_none());
  Ok(())
}
