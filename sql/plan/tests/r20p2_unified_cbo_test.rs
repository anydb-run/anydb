//! Tests for r20p2 cost-based access-path and join-algorithm selection with
//! explicit CPU/IO/RPC cost modeling.

use std::num::NonZeroU32;

use anydb_base::{ColId, DatabaseId, IndexId, OrgId, RoleId, SchemaId, TableId, TierPolicy};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_USER_OID, IndexMeta, ReplicaIdentity, TableMeta,
};
use anydb_plan::opt::{
  AccessPath, AccessProbe, IndexPredicate, IndexProbe, RuntimeFilterKind,
  join::{JoinEdge, JoinKindPlan, RelStat, index_lookup_join_cost, reorder},
  select_access_path,
};
use anydb_spi_type::SqlType;
use hipstr::LocalHipStr;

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
  assert_eq!(
    high_choice.map(|c| c.index.index_id),
    Some(IndexId::new(10))
  );

  let (cov_path, ..) = select_access_path(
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
  let rf = plan
    .runtime_filter
    .as_ref()
    .expect("hash join must emit runtime filter hint");
  assert_eq!(rf.kind, RuntimeFilterKind::HashJoinBuild);
  assert_eq!(rf.build_row_cnt, 100_000);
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
