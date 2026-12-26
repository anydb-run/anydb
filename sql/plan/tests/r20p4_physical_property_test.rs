//! Tests for `r20p4`: explicit `PhysicalProperty` propagation, mixed-direction
//! group prefix streaming, multi-column composite PK/index `Sort` elimination,
//! and the non-swapping join ordering contract.

use std::error;

use anydb_base::{ColId, SqlType, TableId, TierPolicy};
use anydb_expr::{ExprId, ExprNode};
use anydb_plan::{
  ExprTy, JoinNode, PlanId, PlanIr, PlanNode, ProjectItem, ScanNode,
  ir::{ScanOrder, ScanOrderKey, SortKey},
  opt::{
    JoinKindPlan, ReorderReport,
    order::{
      PhysicalProperty, SortItem, order_satisfies_group, resolve_group_order_with_report,
      resolve_sort_with_report,
    },
  },
};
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
  assert_eq!(contract.leaf(), left);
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
  Ok(())
}
