//! Tests for `r20p4`: explicit `PhysicalProperty` propagation, mixed-direction
//! group prefix streaming, multi-column composite PK/index `Sort` elimination,
//! and the non-swapping join ordering contract.

use std::error;

use anydb_base::{ColId, IndexId, TableId, TierPolicy};
use anydb_expr::{ExprId, ExprNode};
use anydb_plan::{
  ExprTy, IndexScanNode, JoinNode, PlanId, PlanIr, PlanNode, ProjectItem, ScanNode, ValuesNode,
  ir::{ScanOrder, ScanOrderKey, SortKey},
  opt::{
    JoinKindPlan, ReorderReport,
    order::{
      PhysicalProperty, SortItem, order_satisfies_group, resolve_group_order_with_report,
      resolve_sort_with_report,
    },
  },
};
use anydb_spi_type::SqlType;
use anydb_sql_ir::{JoinKind, NullOrder, SortDir};

type TestResult = Result<(), Box<dyn error::Error>>;

const fn ty(sql_type: SqlType, nullable: bool) -> ExprTy {
  ExprTy { sql_type, nullable }
}

fn key(col: u32, dir: SortDir, null_order: NullOrder, nullable: bool) -> ScanOrderKey {
  ScanOrderKey {
    col_id: ColId::new(col),
    dir,
    null_order,
    nullable,
  }
}

fn push_scan(
  plan: &mut PlanIr,
  cols: &[u32],
  key_slot: Option<u32>,
  filter: Option<ExprId>,
  order_li: Vec<ScanOrder>,
) -> Result<PlanId, Box<dyn error::Error>> {
  let start = u32::try_from(plan.col_ref_li.len())?;
  for &c in cols {
    plan.push_col_ref(ColId::new(c))?;
  }
  let end = u32::try_from(plan.col_ref_li.len())?;
  Ok(plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 0,
    col_li: start..end,
    key_slot,
    sys_col_li: Vec::new(),
    filter,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li,
  })))?)
}

#[test]
fn physical_property_satisfies_mixed_dir_group_and_fixed_cols() {
  let provided = PhysicalProperty {
    sort_item_li: vec![
      SortItem {
        col_id: ColId::new(1),
        dir: SortDir::Asc,
        null_order: NullOrder::First,
        nullable: false,
      },
      SortItem {
        col_id: ColId::new(2),
        dir: SortDir::Desc,
        null_order: NullOrder::Last,
        nullable: true,
      },
      SortItem {
        col_id: ColId::new(3),
        dir: SortDir::Asc,
        null_order: NullOrder::First,
        nullable: false,
      },
    ],
    group_prefix_li: Vec::new(),
    fixed_li: vec![ColId::new(1)],
  };

  // Mixed-direction group prefix and permutation both satisfy.
  let req_group =
    PhysicalProperty::with_group_prefix(vec![ColId::new(3), ColId::new(2)], Vec::new());
  assert!(provided.satisfies(&req_group));

  // Uncovered column beyond a gap does not satisfy.
  let req_gap = PhysicalProperty::with_group_prefix(vec![ColId::new(2), ColId::new(4)], Vec::new());
  assert!(!provided.satisfies(&req_gap));

  // Equality-fixed leading column skips col 1 so sort on (col 2 DESC NULLS LAST, col 3 ASC) satisfies.
  let req_sort = PhysicalProperty {
    sort_item_li: vec![
      SortItem {
        col_id: ColId::new(2),
        dir: SortDir::Desc,
        null_order: NullOrder::Last,
        nullable: true,
      },
      SortItem {
        col_id: ColId::new(3),
        dir: SortDir::Asc,
        null_order: NullOrder::First,
        nullable: false,
      },
    ],
    group_prefix_li: Vec::new(),
    fixed_li: Vec::new(),
  };
  assert!(provided.satisfies(&req_sort));

  // Nullable column with mismatched null order must not satisfy.
  let req_bad_null = PhysicalProperty {
    sort_item_li: vec![SortItem {
      col_id: ColId::new(2),
      dir: SortDir::Desc,
      null_order: NullOrder::First,
      nullable: true,
    }],
    group_prefix_li: Vec::new(),
    fixed_li: Vec::new(),
  };
  assert!(!provided.satisfies(&req_bad_null));

  // Mixed-direction ScanOrder satisfies grouping.
  let mixed_order = ScanOrder {
    key_li: vec![
      key(1, SortDir::Asc, NullOrder::First, false),
      key(2, SortDir::Desc, NullOrder::Last, true),
    ],
  };
  assert!(order_satisfies_group(
    &mixed_order,
    &[ColId::new(1), ColId::new(2)],
    &[]
  ));
  assert!(order_satisfies_group(
    &mixed_order,
    &[ColId::new(2), ColId::new(1)],
    &[]
  ));
}

#[test]
fn join_order_contract_accepts_only_non_swapping_pk_lookup() -> TestResult {
  let pk_asc = ScanOrder {
    key_li: vec![
      key(1, SortDir::Asc, NullOrder::First, false),
      key(2, SortDir::Asc, NullOrder::First, false),
    ],
  };
  let mut plan = PlanIr::new();
  let left = push_scan(&mut plan, &[1, 2], Some(0), None, vec![pk_asc.clone()])?;
  let right = push_scan(&mut plan, &[10], Some(0), None, Vec::new())?;
  let join_id = plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Left,
    left,
    right,
    on: None,
  }))?;
  let c0 = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, false))?;
  let p0 = plan.push_project_item(ProjectItem {
    expr: c0,
    name_id: 0,
  })?;
  let proj = plan.push_node(PlanNode::Project {
    input: join_id,
    item_li: p0..p0 + 1,
  })?;
  let sort_key = SortKey {
    expr: c0,
    dir: SortDir::Asc,
    null_order: NullOrder::Last,
  };

  // Without report no join algorithm is known to preserve left order.
  assert!(
    resolve_sort_with_report(&plan.as_ref(), proj, &[sort_key], None, &|_| {
      NullOrder::Last
    })
    .is_none()
  );

  // MergeJoin has no executor, so its old order-preservation claim is refused.
  let mut merge_report = ReorderReport::default();
  merge_report
    .join_kind_li
    .insert(join_id, JoinKindPlan::MergeJoin);
  assert!(
    resolve_sort_with_report(
      &plan.as_ref(),
      proj,
      &[sort_key],
      Some(&merge_report),
      &|_| NullOrder::Last
    )
    .is_none()
  );

  // Left/semi PkLookupJoin lowers without swapping output and keeps left order.
  let mut index_report = ReorderReport::default();
  index_report.index_join_li.insert(join_id);
  let contract = resolve_sort_with_report(
    &plan.as_ref(),
    proj,
    &[sort_key],
    Some(&index_report),
    &|_| NullOrder::Last,
  )
  .ok_or("expected PkLookupJoin sort propagation")?;
  assert_eq!(contract.leaf_opt(), Some(left));
  assert!(contract.accepts(&pk_asc));

  // Inner PkLookupJoin may swap output sides, so left order must not propagate.
  let mut inner_plan = PlanIr::new();
  let inner_left = push_scan(&mut inner_plan, &[1, 2], Some(0), None, vec![pk_asc])?;
  let inner_right = push_scan(&mut inner_plan, &[10], Some(0), None, Vec::new())?;
  let inner_join = inner_plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Inner,
    left: inner_left,
    right: inner_right,
    on: None,
  }))?;
  let inner_c0 = inner_plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, false))?;
  let inner_item = inner_plan.push_project_item(ProjectItem {
    expr: inner_c0,
    name_id: 0,
  })?;
  let inner_proj = inner_plan.push_node(PlanNode::Project {
    input: inner_join,
    item_li: inner_item..inner_item + 1,
  })?;
  let inner_key = SortKey {
    expr: inner_c0,
    dir: SortDir::Asc,
    null_order: NullOrder::Last,
  };
  let mut inner_report = ReorderReport::default();
  inner_report.index_join_li.insert(inner_join);
  assert!(
    resolve_sort_with_report(
      &inner_plan.as_ref(),
      inner_proj,
      &[inner_key],
      Some(&inner_report),
      &|_| NullOrder::Last
    )
    .is_none()
  );

  // A guaranteed Sort still satisfies a group-order contract.
  let mut sort_plan = PlanIr::new();
  let sort_scan = push_scan(&mut sort_plan, &[1, 2], Some(0), None, Vec::new())?;
  let sc0 = sort_plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, false))?;
  let sc1 = sort_plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8, false))?;
  let s_in = sort_plan.mark_sort_key();
  sort_plan.push_sort_key(SortKey {
    expr: sc0,
    dir: SortDir::Asc,
    null_order: NullOrder::First,
  })?;
  sort_plan.push_sort_key(SortKey {
    expr: sc1,
    dir: SortDir::Desc,
    null_order: NullOrder::Last,
  })?;
  let inner_keys = sort_plan.sort_range_tail(s_in)?;
  let inner_sort = sort_plan.push_node(PlanNode::Sort {
    input: sort_scan,
    key_li: inner_keys,
  })?;
  let grp_contract =
    resolve_group_order_with_report(&sort_plan.as_ref(), inner_sort, &[sc0, sc1], None)
      .ok_or("expected guaranteed GroupOrderContract")?;
  assert!(grp_contract.is_guaranteed());
  assert_eq!(grp_contract.leaf_opt(), None);
  let sorted_key = SortKey {
    expr: sc0,
    dir: SortDir::Asc,
    null_order: NullOrder::First,
  };
  let sort_contract = resolve_sort_with_report(
    &sort_plan.as_ref(),
    inner_sort,
    &[sorted_key],
    None,
    &|_| NullOrder::First,
  )
  .ok_or("expected guaranteed SortContract")?;
  assert!(sort_contract.is_guaranteed());
  assert_eq!(sort_contract.leaf_opt(), None);
  let mismatched_key = SortKey {
    expr: sc1,
    dir: SortDir::Asc,
    null_order: NullOrder::First,
  };
  assert!(
    resolve_sort_with_report(
      &sort_plan.as_ref(),
      inner_sort,
      &[mismatched_key],
      None,
      &|_| NullOrder::First,
    )
    .is_none()
  );
  Ok(())
}

#[test]
fn values_leaf_resolves_no_order_contract() -> TestResult {
  let mut plan = PlanIr::new();
  let i8_ty = ty(SqlType::Int8, false);
  let one = plan.push_expr(ExprNode::Int8(1), i8_ty)?;
  let r_start = u32::try_from(plan.expr_ref_li.len())?;
  plan.push_expr_ref(one)?;
  let r_end = u32::try_from(plan.expr_ref_li.len())?;
  let values = plan.push_node(PlanNode::Values(ValuesNode {
    item_li: r_start..r_end,
    col_len: 1,
  }))?;
  let key_expr = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
  let sort_key = SortKey {
    expr: key_expr,
    dir: SortDir::Asc,
    null_order: NullOrder::First,
  };
  assert!(
    resolve_sort_with_report(&plan.as_ref(), values, &[sort_key], None, &|_| {
      NullOrder::First
    },)
    .is_none()
  );
  assert!(resolve_group_order_with_report(&plan.as_ref(), values, &[key_expr], None).is_none());
  Ok(())
}

#[test]
fn index_scan_leaf_binds_order_and_rejects_mismatched_direction() -> TestResult {
  let mut plan = PlanIr::new();
  let start = u32::try_from(plan.col_ref_li.len())?;
  plan.col_ref_li.extend([ColId::new(1), ColId::new(2)]);
  let end = u32::try_from(plan.col_ref_li.len())?;
  let asc_order = ScanOrder {
    key_li: vec![key(2, SortDir::Asc, NullOrder::First, true)],
  };
  let desc_order = ScanOrder {
    key_li: vec![key(2, SortDir::Desc, NullOrder::Last, true)],
  };
  let index_scan = plan.push_node(PlanNode::IndexScan(Box::new(IndexScanNode {
    table_id: TableId::new(1),
    index_id: IndexId::new(1),
    schema_sig: 0,
    col_li: start..end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    index_only: false,
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: vec![asc_order.clone(), desc_order.clone()],
  })))?;
  let key_expr = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8, true))?;
  let sort_key = SortKey {
    expr: key_expr,
    dir: SortDir::Asc,
    null_order: NullOrder::First,
  };
  let contract = resolve_sort_with_report(&plan.as_ref(), index_scan, &[sort_key], None, &|_| {
    NullOrder::First
  })
  .ok_or("expected index scan sort contract")?;
  assert_eq!(contract.leaf_opt(), Some(index_scan));
  assert!(contract.accepts(&asc_order));
  assert!(!contract.accepts(&desc_order));
  Ok(())
}

#[test]
fn mixed_direction_order_groups_any_prefix_but_does_not_satisfy_directed_sort() -> TestResult {
  let mixed = ScanOrder {
    key_li: vec![
      key(1, SortDir::Asc, NullOrder::First, true),
      key(2, SortDir::Desc, NullOrder::Last, true),
    ],
  };
  let mut plan = PlanIr::new();
  let scan = push_scan(&mut plan, &[1, 2], Some(0), None, vec![mixed.clone()])?;
  let c1 = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
  let c2 = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8, true))?;
  let group_12 = resolve_group_order_with_report(&plan.as_ref(), scan, &[c1, c2], None)
    .ok_or("expected group contract over columns 1,2")?;
  assert!(group_12.accepts(&mixed));
  let group_21 = resolve_group_order_with_report(&plan.as_ref(), scan, &[c2, c1], None)
    .ok_or("expected group contract over columns 2,1")?;
  assert!(group_21.accepts(&mixed));
  let k1 = SortKey {
    expr: c1,
    dir: SortDir::Asc,
    null_order: NullOrder::First,
  };
  let k2 = SortKey {
    expr: c2,
    dir: SortDir::Asc,
    null_order: NullOrder::First,
  };
  let sort_contract =
    resolve_sort_with_report(&plan.as_ref(), scan, &[k1, k2], None, &|_| NullOrder::First)
      .ok_or("expected sort contract over columns 1,2")?;
  assert_eq!(sort_contract.leaf_opt(), Some(scan));
  assert!(!sort_contract.accepts(&mixed));
  Ok(())
}
