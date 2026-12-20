//! Tests for r20p2 unified cost-based access-path and join-algorithm selection
//! with `(PlanId, PropHash)` memoization and explicit CPU/IO/RPC cost modeling.

use std::{error, num::NonZeroU32};

use anydb_base::{
  ColId, DatabaseId, IndexId, OrgId, RoleId, SchemaId, ScopeId, SqlType, TableId, TierPolicy,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_USER_OID, IndexMeta, ReplicaIdentity, TableMeta,
};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_plan::{
  StatsCatalog,
  ir::{ExprTy, JoinNode, PlanId, PlanIr, PlanNode, ScanNode, StmtKind},
  opt::{
    AccessPath, AccessProbe, ColumnStat, IndexPredicate, IndexProbe, TableStat,
    estimate_plan_cost,
    join::{JoinEdge, JoinKindPlan, RelStat, index_lookup_join_cost, reorder},
    reorder::{RequiredProp, TaskKind, TaskMemo, find_best_task},
    select_access_path,
  },
};
use anydb_sql_ir::JoinKind;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};

type TestResult = Result<(), Box<dyn error::Error>>;

const BOOL_TY: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};

fn build_meta(table_id: u64, col_li: &[(&str, SqlType)], idx_li: Vec<IndexMeta>) -> TableMeta {
  let mut column_li = Vec::with_capacity(col_li.len());
  for (i, (name, ty)) in col_li.iter().enumerate() {
    let mut col = ColumnMeta::new(ColId::new((i + 1) as u32), name, *ty);
    col.not_null = true;
    column_li.push(col);
  }
  let constraint_li = if !col_li.is_empty() {
    vec![ConstraintMeta {
      name: LocalHipStr::from("pk"),
      pg_oid: NonZeroU32::new(FIRST_USER_OID + 1_000 + table_id as u32).expect("non-zero oid"),
      kind: ConstraintKind::PrimaryKey,
      conenforced: true,
      convalidated: true,
      conperiod: false,
      col_li: vec![ColId::new(1)],
      expr_raw: None,
    }]
  } else {
    Vec::new()
  };
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(table_id),
    name: LocalHipStr::from("tbl"),
    pg_oid: FIRST_USER_OID + table_id as u32,
    phys_table_id: table_id as i64,
    scope_id: Some(ScopeId::new(1)),
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li,
    constraint_li,
    foreign_key_li: Vec::new(),
    index_li: idx_li,
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn btree_idx(id: u64, key_col_li: Vec<ColId>) -> IndexMeta {
  IndexMeta::new(IndexId::new(id), "idx", id as u32, key_col_li)
}

fn push_scan(plan: &mut PlanIr, table_id: u64, col_cnt: u32) -> Result<PlanId, Box<dyn error::Error>> {
  let start = u32::try_from(plan.col_ref_li.len())?;
  for idx in 1..=col_cnt {
    plan.push_col_ref(ColId::new(idx))?;
  }
  let end = u32::try_from(plan.col_ref_li.len())?;
  Ok(plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(table_id),
    schema_sig: 1,
    scope_id: Some(ScopeId::new(1)),
    col_li: start..end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?)
}

fn eq_col_const(plan: &mut PlanIr, slot: u32, value: i64) -> Result<ExprId, Box<dyn error::Error>> {
  let lhs = plan.push_expr(
    ExprNode::Column(slot),
    ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    },
  )?;
  let rhs = plan.push_expr(
    ExprNode::Int8(value),
    ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    },
  )?;
  Ok(plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: lhs,
      right: rhs,
    },
    BOOL_TY,
  )?)
}

#[test]
fn low_selectivity_secondary_index_falls_back_to_table_scan() {
  let meta = build_meta(
    1,
    &[
      ("id", SqlType::Int8),
      ("status", SqlType::Int8),
      ("payload", SqlType::Text),
    ],
    vec![btree_idx(10, vec![ColId::new(2)])],
  );
  let pred_li = [IndexPredicate::range(ColId::new(2))];
  let proj_all = [ColId::new(1), ColId::new(2), ColId::new(3)];
  let proj_cov = [ColId::new(2)];

  let (low_path, low_choice, low_cost) = select_access_path(
    &meta,
    &AccessProbe {
      probe: IndexProbe {
        pred_li: &pred_li,
        projection_li: &proj_all,
        ..IndexProbe::default()
      },
      table_row_cnt: 500_000.0,
      selectivity: 0.4,
      correlation: 0.0,
      row_width: 128.0,
    },
  );
  assert_eq!(low_path, AccessPath::TableScan);
  assert!(low_choice.is_none());
  assert!(low_cost.io_cost > 0.0);

  let (high_path, high_choice, _) = select_access_path(
    &meta,
    &AccessProbe {
      probe: IndexProbe {
        pred_li: &pred_li,
        projection_li: &proj_all,
        ..IndexProbe::default()
      },
      table_row_cnt: 500_000.0,
      selectivity: 0.001,
      correlation: 0.0,
      row_width: 128.0,
    },
  );
  assert_eq!(high_path, AccessPath::IndexLookUp);
  assert_eq!(high_choice.map(|c| c.index.index_id), Some(IndexId::new(10)));

  let (cov_path, _, _) = select_access_path(
    &meta,
    &AccessProbe {
      probe: IndexProbe {
        pred_li: &pred_li,
        projection_li: &proj_cov,
        ..IndexProbe::default()
      },
      table_row_cnt: 500_000.0,
      selectivity: 0.4,
      correlation: 0.0,
      row_width: 128.0,
    },
  );
  assert_eq!(cov_path, AccessPath::IndexOnly);
}

#[test]
fn large_outer_table_does_not_pick_index_join_over_hash_join() {
  let rel_li = [
    RelStat::new(100_000.0, 100_000, false),
    RelStat::new(100_000.0, 100_000, false),
  ];
  let mut edge = JoinEdge::new(0, 1, 1.0 / 100_000.0, true);
  edge.pk_lookup_right = true;

  let plan = reorder(&rel_li, &[edge]).expect("join plan");
  assert_eq!(plan.kind, JoinKindPlan::HashJoin);
  assert!(!plan.use_index_join);
  assert!(plan.runtime_filter.is_some());
  assert!(index_lookup_join_cost(100_000.0, 100_000.0, 1.0 / 100_000.0) > 200_000.0);

  // Small outer driving huge PK-indexed inner picks IndexJoin.
  let small_outer = [
    RelStat::new(10.0, 10, false),
    RelStat::new(100_000.0, 100_000, false),
  ];
  let mut small_edge = JoinEdge::new(0, 1, 1.0 / 100_000.0, true);
  small_edge.pk_lookup_right = true;
  let idx_plan = reorder(&small_outer, &[small_edge]).expect("index join plan");
  assert!(idx_plan.use_index_join);
  assert!(idx_plan.runtime_filter.is_none());
}

#[test]
fn find_best_task_memoizes_by_plan_and_prop_hash() -> TestResult {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let left = push_scan(&mut plan, 1, 2)?;
  let right = push_scan(&mut plan, 2, 2)?;
  let filter_expr = eq_col_const(&mut plan, 1, 7)?;
  let filtered_left = plan.push_node(PlanNode::Filter {
    input: left,
    pred: filter_expr,
  })?;
  let l_col = plan.push_expr(
    ExprNode::Column(1),
    ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    },
  )?;
  let r_col = plan.push_expr(
    ExprNode::Column(3),
    ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    },
  )?;
  let on = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: l_col,
      right: r_col,
    },
    BOOL_TY,
  )?;
  let root = plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Inner,
    left: filtered_left,
    right,
    on: Some(on),
  }))?;
  plan.root = root;

  let mut stats = StatsCatalog::new();
  let mut col_stat = ColumnStat::from_sample(SqlType::Int8, &[1.0, 2.0, 3.0], 100_000, 4);
  col_stat.ndv = 2;
  let id_stat = ColumnStat::from_sample(SqlType::Int8, &[1.0, 2.0, 3.0], 100_000, 4);
  stats.insert_with_col_li(
    TableId::new(1),
    &[ColId::new(1), ColId::new(2)],
    TableStat::new(100_000, vec![id_stat, col_stat]),
  );
  stats.insert(TableId::new(2), TableStat::new(100_000, Vec::new()));

  let mut catalog: HashMap<TableId, TableMeta> = HashMap::new();
  catalog.insert(
    TableId::new(1),
    build_meta(
      1,
      &[("id", SqlType::Int8), ("k", SqlType::Int8)],
      vec![btree_idx(11, vec![ColId::new(2)])],
    ),
  );
  catalog.insert(
    TableId::new(2),
    build_meta(2, &[("id", SqlType::Int8), ("v", SqlType::Int8)], Vec::new()),
  );

  let prop_any = RequiredProp::any();
  let prop_ord = RequiredProp {
    ordered_col_li: vec![ColId::new(1)],
    desc: false,
    limit: Some(50),
    prefer_cop: true,
  };
  let mut memo = TaskMemo::new();
  let plan_ref = plan.as_ref();

  let t1 = find_best_task(&plan_ref, root, &prop_any, &stats, Some(&catalog), &mut memo);
  assert_eq!(t1.kind, TaskKind::HashJoin);
  assert!(t1.runtime_filter.is_some());
  assert!(t1.cpu_cost > 0.0 && t1.io_cost > 0.0 && t1.net_cost > 0.0);

  let entries_after_first = memo.entry_cnt();
  let t1_again = find_best_task(&plan_ref, root, &prop_any, &stats, Some(&catalog), &mut memo);
  assert_eq!(t1.kind, t1_again.kind);
  assert_eq!(t1.plan_id, t1_again.plan_id);
  assert_eq!(t1.prop_hash, t1_again.prop_hash);
  assert_eq!(t1.total_cost.to_bits(), t1_again.total_cost.to_bits());
  assert_eq!(memo.entry_cnt(), entries_after_first);
  assert!(memo.hit_cnt >= 1);

  let _t2 = find_best_task(&plan_ref, root, &prop_ord, &stats, Some(&catalog), &mut memo);
  let node_cnt = plan.node_li.len();
  let prop_cnt = 2usize;
  assert!(memo.entry_cnt() <= node_cnt * prop_cnt);

  let cost_map = estimate_plan_cost(&plan_ref, root, &stats, None);
  let scan_cost = cost_map.get(&left).ok_or("missing scan cost")?;
  assert!(scan_cost.cpu_cost > 0.0 && scan_cost.io_cost > 0.0 && scan_cost.net_cost > 0.0);
  Ok(())
}
