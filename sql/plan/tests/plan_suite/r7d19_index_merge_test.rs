//! r7d19: disjunctive `OR` multi-index `IndexMerge` planning and cost tests.

use core::num::NonZeroU32;

use anydb_base::{
  ColId, DatabaseId, IndexId, KeyBound, OrgId, SchemaId, ScopeId, SqlType, TableId, TierPolicy,
};
use anydb_catalog::{ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_USER_OID, TableMeta};
use anydb_expr::{BinaryOp, ExprNode};
use anydb_plan::{
  BoundValue, Error, NoStatsCatalog, PlanId, PlanIr, PlanNode, ScanNode, Slot, StatsCatalog,
  TableSnapshot,
  opt::{
    AccessPath, ColumnStat, IndexMergeBranchChoice, IndexPredicate, OptimizerPipeline,
    OrBranchProbe, SplitterCtx, TableStat, TiKvPushdownSplitter, select_index_merge_path,
  },
};
use anydb_sql_dialect::PgDialect;

use crate::support::{SharedTableSpec, expr, index, shared_table};

fn orders_table() -> TableSnapshot {
  let mut snap = shared_table(SharedTableSpec {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(10),
    name: "orders",
    scope_id: ScopeId::new(1),
    phys_table_id: 1034,
    col_li: &[
      ("id", SqlType::Int8),
      ("a", SqlType::Int8),
      ("b", SqlType::Int8),
      ("c", SqlType::Int8),
    ],
  });
  snap.meta.constraint_li = vec![ConstraintMeta {
    pg_oid: NonZeroU32::new(FIRST_USER_OID).expect("non-zero oid"),
    name: "orders_pkey".into(),
    kind: ConstraintKind::PrimaryKey,
    col_li: vec![ColId::new(1)],
    conenforced: true,
    conperiod: false,
    convalidated: true,
    expr_raw: None,
  }];
  snap.meta.index_li = vec![
    index(201, vec![ColId::new(2), ColId::new(4)]),
    index(202, vec![ColId::new(3)]),
  ];
  snap
}

fn stats_with_rows(table_id: TableId, row_cnt: u64, ndv: u64) -> StatsCatalog {
  let mut stats = StatsCatalog::new();
  stats.insert(
    table_id,
    TableStat {
      row_cnt,
      col_li: vec![
        ColumnStat {
          kind: SqlType::Int8,
          numeric_prec: None,
          numeric_scale: None,
          ndv: row_cnt.max(1),
          null_frac: 0.0,
          histogram: None,
          byte_histogram: None,
          top_n: None,
          correlation: 1.0,
          sketch: None,
        },
        ColumnStat {
          kind: SqlType::Int8,
          numeric_prec: None,
          numeric_scale: None,
          ndv,
          null_frac: 0.0,
          histogram: None,
          byte_histogram: None,
          top_n: None,
          correlation: 0.0,
          sketch: None,
        },
        ColumnStat {
          kind: SqlType::Int8,
          numeric_prec: None,
          numeric_scale: None,
          ndv,
          null_frac: 0.0,
          histogram: None,
          byte_histogram: None,
          top_n: None,
          correlation: 0.0,
          sketch: None,
        },
        ColumnStat {
          kind: SqlType::Int8,
          numeric_prec: None,
          numeric_scale: None,
          ndv,
          null_frac: 0.0,
          histogram: None,
          byte_histogram: None,
          top_n: None,
          correlation: 0.0,
          sketch: None,
        },
      ],
    },
  );
  stats
}

fn build_or_scan_plan(
  table: &TableSnapshot,
  col_a: u32,
  val_a: i64,
  col_b: u32,
  val_b: i64,
  op_b: BinaryOp,
) -> Result<(PlanIr, PlanId), Error> {
  let mut plan = PlanIr::new();
  let c_start = u32::try_from(plan.col_ref_li.len()).map_err(|_| Error::Internal("overflow"))?;
  plan
    .col_ref_li
    .extend([ColId::new(1), ColId::new(2), ColId::new(3), ColId::new(4)]);
  let c_end = u32::try_from(plan.col_ref_li.len()).map_err(|_| Error::Internal("overflow"))?;

  let left_col = expr(&mut plan, ExprNode::Column(col_a), SqlType::Int8)?;
  let left_lit = expr(&mut plan, ExprNode::Int8(val_a), SqlType::Int8)?;
  let eq_a = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: left_col,
      right: left_lit,
    },
    SqlType::Bool,
  )?;

  let right_col = expr(&mut plan, ExprNode::Column(col_b), SqlType::Int8)?;
  let right_lit = expr(&mut plan, ExprNode::Int8(val_b), SqlType::Int8)?;
  let cmp_b = expr(
    &mut plan,
    ExprNode::Binary {
      op: op_b,
      left: right_col,
      right: right_lit,
    },
    SqlType::Bool,
  )?;

  let or_pred = expr(&mut plan, ExprNode::Or(eq_a, cmp_b), SqlType::Bool)?;
  let scan_id = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: table.meta.table_id,
    schema_sig: 1,
    scope_id: table.meta.scope_id,
    col_li: c_start..c_end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  let root = plan.push_node(PlanNode::Filter {
    input: scan_id,
    pred: or_pred,
  })?;
  plan.root = root;
  Ok((plan, scan_id))
}

#[test]
fn select_index_merge_path_picks_selective_union_and_rejects_high_selectivity() {
  let table = orders_table();
  let p1 = [IndexPredicate::eq(ColId::new(2))];
  let p2 = [IndexPredicate::eq(ColId::new(3))];
  let branches = [
    OrBranchProbe {
      pred_li: &p1,
      selectivity: 0.002,
      correlation: 0.0,
    },
    OrBranchProbe {
      pred_li: &p2,
      selectivity: 0.003,
      correlation: 0.0,
    },
  ];
  let choice = select_index_merge_path(&table.meta, &branches, 1_000_000.0, 64.0)
    .expect("selective OR should choose IndexMerge");
  assert_eq!(choice.cost.path, AccessPath::IndexMerge);
  assert_eq!(choice.branch_li.len(), 2);
  assert!(matches!(
    choice.branch_li[0],
    IndexMergeBranchChoice::Index(c) if c.index.index_id == IndexId::new(201)
  ));
  assert!(matches!(
    choice.branch_li[1],
    IndexMergeBranchChoice::Index(c) if c.index.index_id == IndexId::new(202)
  ));

  // High selectivity branches must fall back to SeqScan.
  let wide = [
    OrBranchProbe {
      pred_li: &p1,
      selectivity: 0.4,
      correlation: 0.0,
    },
    OrBranchProbe {
      pred_li: &p2,
      selectivity: 0.4,
      correlation: 0.0,
    },
  ];
  assert!(select_index_merge_path(&table.meta, &wide, 1_000_000.0, 64.0).is_none());

  // An unindexed branch disables IndexMerge.
  let unindexed = [IndexPredicate::eq(ColId::new(4))];
  let mixed = [
    OrBranchProbe {
      pred_li: &p1,
      selectivity: 0.001,
      correlation: 0.0,
    },
    OrBranchProbe {
      pred_li: &unindexed,
      selectivity: 0.001,
      correlation: 0.0,
    },
  ];
  assert!(select_index_merge_path(&table.meta, &mixed, 1_000_000.0, 64.0).is_none());
}

#[test]
fn plan_index_merge_attaches_plan_when_cheaper_than_seq_scan() -> Result<(), Error> {
  let table = orders_table();
  let (mut plan, scan_id) = build_or_scan_plan(&table, 1, 7, 2, 42, BinaryOp::Eq)?;
  let stats = stats_with_rows(table.meta.table_id, 100_000, 1_000);

  assert!(OptimizerPipeline::plan_index_merge(
    &mut plan, &table, &stats
  ));
  let merge = plan.index_merge_of(scan_id).expect("index merge attached");
  assert_eq!(merge.branch_li.len(), 2);
  assert_eq!(merge.branch_li[0].index_id, Some(IndexId::new(201)));
  assert_eq!(merge.branch_li[1].index_id, Some(IndexId::new(202)));
  assert_eq!(merge.branch_li[0].range_li.len(), 1);
  assert_eq!(merge.branch_li[1].range_li.len(), 1);

  // Cost estimator and pushdown splitter observe the attached IndexMerge plan.
  let cost_map = OptimizerPipeline::estimate_cost(&plan.as_ref(), plan.root, &stats, None);
  assert!(cost_map[&scan_id].row_cnt < 1_000.0);
  let push = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root)?;
  assert!(push.exec_li.is_empty());

  // High selectivity (NDV=2 -> 0.5 per branch) falls back to SeqScan.
  let (mut wide_plan, wide_scan_id) = build_or_scan_plan(&table, 1, 7, 2, 42, BinaryOp::Eq)?;
  let wide_stats = stats_with_rows(table.meta.table_id, 100_000, 2);
  assert!(!OptimizerPipeline::plan_index_merge(
    &mut wide_plan,
    &table,
    &wide_stats
  ));
  assert!(wide_plan.index_merge_of(wide_scan_id).is_none());
  Ok(())
}

#[test]
fn plan_index_merge_supports_primary_key_plus_secondary_index_and_skips_unindexed()
-> Result<(), Error> {
  let table = orders_table();
  let stats = stats_with_rows(table.meta.table_id, 100_000, 1_000);

  // `id = 5 OR b = 42` uses PRIMARY + idx_b.
  let (mut pk_or_idx, scan_id) = build_or_scan_plan(&table, 0, 5, 2, 42, BinaryOp::Eq)?;
  assert!(OptimizerPipeline::plan_index_merge(
    &mut pk_or_idx,
    &table,
    &stats
  ));
  let merge = pk_or_idx
    .index_merge_of(scan_id)
    .expect("pk + idx merge attached");
  assert_eq!(merge.branch_li[0].index_id, None);
  assert_eq!(merge.branch_li[1].index_id, Some(IndexId::new(202)));
  assert_eq!(merge.branch_li[0].range_li.len(), 1);

  // `a = 5 OR c = 42` cannot merge because `c` has no leading index.
  let (mut unindexed_plan, scan_id_2) = build_or_scan_plan(&table, 1, 5, 3, 42, BinaryOp::Eq)?;
  assert!(!OptimizerPipeline::plan_index_merge(
    &mut unindexed_plan,
    &table,
    &NoStatsCatalog
  ));
  assert!(unindexed_plan.index_merge_of(scan_id_2).is_none());
  Ok(())
}

#[test]
fn plan_index_merge_pk_branch_keeps_unscoped_bounds_for_mode_a_shared_tables() -> Result<(), Error>
{
  let table = orders_table();
  let stats = stats_with_rows(table.meta.table_id, 100_000, 1_000);
  // Mode A scoped table with single Int8 PK (`id = 5 OR b = 42`):
  // `TableStore::row_span` prepends `cached_row_prefix` (with `scope_id`), so
  // the PK branch range must be unscoped 8-byte `encode_i64(5)`.
  let (mut plan, scan_id) = build_or_scan_plan(&table, 0, 5, 2, 42, BinaryOp::Eq)?;
  assert!(OptimizerPipeline::plan_index_merge(
    &mut plan, &table, &stats
  ));
  let merge = plan.index_merge_of(scan_id).expect("pk merge attached");
  assert_eq!(merge.branch_li[0].index_id, None);
  let KeyBound::Included(pk_start) = &merge.branch_li[0].range_li[0].begin else {
    panic!("expected included PK bound");
  };
  assert_eq!(
    pk_start.len(),
    8,
    "IntHandle PK bound on Mode A scoped table must not prepend scope_prefix"
  );
  assert_eq!(pk_start.as_slice(), &anydb_tuple::encode_i64(5));

  // Mode A scoped CommonHandle PK (`(id, a)`) also keeps unscoped key bounds.
  let mut common_meta = table.meta.clone();
  common_meta.constraint_li[0].col_li = vec![ColId::new(1), ColId::new(2)];
  let common_snap = TableSnapshot::from_meta(common_meta);
  let (mut common_plan, common_scan_id) =
    build_or_scan_plan(&common_snap, 0, 5, 2, 42, BinaryOp::Eq)?;
  assert!(OptimizerPipeline::plan_index_merge(
    &mut common_plan,
    &common_snap,
    &stats
  ));
  let common_merge = common_plan
    .index_merge_of(common_scan_id)
    .expect("common pk merge attached");
  let KeyBound::Included(common_start) = &common_merge.branch_li[0].range_li[0].begin else {
    panic!("expected included common PK bound");
  };
  assert_ne!(
    common_start.first().copied(),
    Some(0x04),
    "CommonHandle PK bound must not prepend 0x04 scope prefix"
  );
  Ok(())
}

#[test]
fn plan_index_merge_rejects_unsafe_casts_and_coerces_typed_literals() -> Result<(), Error> {
  let mut typed_meta = TableMeta {
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "i4", SqlType::Int4),
      ColumnMeta::new(ColId::new(3), "d", SqlType::Date),
      ColumnMeta::new(ColId::new(4), "n", SqlType::Numeric),
    ],
    ..orders_table().meta
  };
  typed_meta.index_li = vec![
    index(201, vec![ColId::new(2)]),
    index(202, vec![ColId::new(3)]),
    index(203, vec![ColId::new(4)]),
  ];
  let snap = TableSnapshot::from_meta(typed_meta);
  let stats = stats_with_rows(snap.meta.table_id, 100_000, 1_000);

  let make_scan_filter = |plan: &mut PlanIr, pred| -> Result<(PlanId, ()), Error> {
    let c_start = u32::try_from(plan.col_ref_li.len()).map_err(|_| Error::Internal("overflow"))?;
    plan
      .col_ref_li
      .extend([ColId::new(1), ColId::new(2), ColId::new(3), ColId::new(4)]);
    let c_end = u32::try_from(plan.col_ref_li.len()).map_err(|_| Error::Internal("overflow"))?;
    let scan_id = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
      table_id: snap.meta.table_id,
      schema_sig: 1,
      scope_id: snap.meta.scope_id,
      col_li: c_start..c_end,
      key_slot: Some(0),
      sys_col_li: Vec::new(),
      filter: None,
      tier_policy: TierPolicy::HOT_ONLY,
      order_li: Vec::new(),
    })))?;
    plan.root = plan.push_node(PlanNode::Filter {
      input: scan_id,
      pred,
    })?;
    Ok((scan_id, ()))
  };

  // 1. Safe widening cast on column (`CAST(i4 AS int8) = 7`) + `CAST('2024-01-15' AS date)` succeeds.
  let mut ok_plan = PlanIr::new();
  let i4_col = expr(&mut ok_plan, ExprNode::Column(1), SqlType::Int4)?;
  let i4_wide = expr(
    &mut ok_plan,
    ExprNode::Cast {
      arg: i4_col,
      to: SqlType::Int8,
      type_mod: -1,
    },
    SqlType::Int8,
  )?;
  let seven = expr(&mut ok_plan, ExprNode::Int8(7), SqlType::Int8)?;
  let p_i4 = expr(
    &mut ok_plan,
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: i4_wide,
      right: seven,
    },
    SqlType::Bool,
  )?;
  let d_col = expr(&mut ok_plan, ExprNode::Column(2), SqlType::Date)?;
  let d_txt = expr(&mut ok_plan, ExprNode::Text("2024-01-15"), SqlType::Text)?;
  let d_cast = expr(
    &mut ok_plan,
    ExprNode::Cast {
      arg: d_txt,
      to: SqlType::Date,
      type_mod: -1,
    },
    SqlType::Date,
  )?;
  let p_date = expr(
    &mut ok_plan,
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: d_col,
      right: d_cast,
    },
    SqlType::Bool,
  )?;
  let ok_or = expr(&mut ok_plan, ExprNode::Or(p_i4, p_date), SqlType::Bool)?;
  let (ok_scan, ()) = make_scan_filter(&mut ok_plan, ok_or)?;
  assert!(OptimizerPipeline::plan_index_merge(
    &mut ok_plan,
    &snap,
    &stats
  ));
  assert!(ok_plan.index_merge_of(ok_scan).is_some());

  // 2. Numeric `BoundValue::Numeric` + `id = 5` succeeds.
  let mut num_plan = PlanIr::new();
  let id_col = expr(&mut num_plan, ExprNode::Column(0), SqlType::Int8)?;
  let id_lit = expr(&mut num_plan, ExprNode::Int8(5), SqlType::Int8)?;
  let p_id = expr(
    &mut num_plan,
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: id_col,
      right: id_lit,
    },
    SqlType::Bool,
  )?;
  let n_col = expr(&mut num_plan, ExprNode::Column(3), SqlType::Numeric)?;
  let n_slot = num_plan.push_slot(Slot::Literal(BoundValue::Numeric("42.50".into())))?;
  let n_lit = expr(&mut num_plan, ExprNode::Param(n_slot), SqlType::Numeric)?;
  let p_num = expr(
    &mut num_plan,
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: n_col,
      right: n_lit,
    },
    SqlType::Bool,
  )?;
  let num_or = expr(&mut num_plan, ExprNode::Or(p_id, p_num), SqlType::Bool)?;
  let (num_scan, ()) = make_scan_filter(&mut num_plan, num_or)?;
  assert!(OptimizerPipeline::plan_index_merge(
    &mut num_plan,
    &snap,
    &stats
  ));
  assert!(num_plan.index_merge_of(num_scan).is_some());

  // 3. Reject cross-family cast on column: `CAST(i4 AS text) = '7' OR id = 5`.
  let mut cross_plan = PlanIr::new();
  let c_col = expr(&mut cross_plan, ExprNode::Column(1), SqlType::Int4)?;
  let c_cast = expr(
    &mut cross_plan,
    ExprNode::Cast {
      arg: c_col,
      to: SqlType::Text,
      type_mod: -1,
    },
    SqlType::Text,
  )?;
  let c_txt = expr(&mut cross_plan, ExprNode::Text("7"), SqlType::Text)?;
  let p_cross = expr(
    &mut cross_plan,
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: c_cast,
      right: c_txt,
    },
    SqlType::Bool,
  )?;
  let id2 = expr(&mut cross_plan, ExprNode::Column(0), SqlType::Int8)?;
  let v2 = expr(&mut cross_plan, ExprNode::Int8(5), SqlType::Int8)?;
  let p_id2 = expr(
    &mut cross_plan,
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: id2,
      right: v2,
    },
    SqlType::Bool,
  )?;
  let cross_or = expr(&mut cross_plan, ExprNode::Or(p_cross, p_id2), SqlType::Bool)?;
  make_scan_filter(&mut cross_plan, cross_or)?;
  assert!(!OptimizerPipeline::plan_index_merge(
    &mut cross_plan,
    &snap,
    &stats
  ));

  // 4. Reject narrowing cast on column (`CAST(i4 AS int2) = 7`) and float/overflowing literal on int4.
  let mut bad_lit_plan = PlanIr::new();
  let b_col = expr(&mut bad_lit_plan, ExprNode::Column(1), SqlType::Int4)?;
  let b_lit = expr(&mut bad_lit_plan, ExprNode::Float8(1.5), SqlType::Float8)?;
  let p_flt = expr(
    &mut bad_lit_plan,
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: b_col,
      right: b_lit,
    },
    SqlType::Bool,
  )?;
  let id3 = expr(&mut bad_lit_plan, ExprNode::Column(0), SqlType::Int8)?;
  let v3 = expr(&mut bad_lit_plan, ExprNode::Int8(5), SqlType::Int8)?;
  let p_id3 = expr(
    &mut bad_lit_plan,
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: id3,
      right: v3,
    },
    SqlType::Bool,
  )?;
  let bad_or = expr(&mut bad_lit_plan, ExprNode::Or(p_flt, p_id3), SqlType::Bool)?;
  make_scan_filter(&mut bad_lit_plan, bad_or)?;
  assert!(!OptimizerPipeline::plan_index_merge(
    &mut bad_lit_plan,
    &snap,
    &stats
  ));

  let mut narrow_plan = PlanIr::new();
  let n_col = expr(&mut narrow_plan, ExprNode::Column(1), SqlType::Int4)?;
  let n_cast = expr(
    &mut narrow_plan,
    ExprNode::Cast {
      arg: n_col,
      to: SqlType::Int2,
      type_mod: -1,
    },
    SqlType::Int2,
  )?;
  let n_lit = expr(&mut narrow_plan, ExprNode::Int2(7), SqlType::Int2)?;
  let p_nar = expr(
    &mut narrow_plan,
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: n_cast,
      right: n_lit,
    },
    SqlType::Bool,
  )?;
  let id4 = expr(&mut narrow_plan, ExprNode::Column(0), SqlType::Int8)?;
  let v4 = expr(&mut narrow_plan, ExprNode::Int8(5), SqlType::Int8)?;
  let p_id4 = expr(
    &mut narrow_plan,
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: id4,
      right: v4,
    },
    SqlType::Bool,
  )?;
  let nar_or = expr(&mut narrow_plan, ExprNode::Or(p_nar, p_id4), SqlType::Bool)?;
  make_scan_filter(&mut narrow_plan, nar_or)?;
  assert!(!OptimizerPipeline::plan_index_merge(
    &mut narrow_plan,
    &snap,
    &stats
  ));
  Ok(())
}
