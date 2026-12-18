//! Cold-tier scan routing in the pushdown splitter.

use anydb_base::{IndexId, StorageEpoch, StorageTier, TableId, TierPolicy, TierWritePolicy, Tso};
use anydb_plan::{
  Error, PlanIr, PlanNode, ScanNode, ScanRoute,
  ir::{AggregateNode, IndexScanNode},
  opt::{LocalExec, SplitterCtx, TiKvPushdownSplitter},
};
use anydb_sql_dialect::PgDialect;

fn scan(policy: TierPolicy) -> Result<PlanIr, Error> {
  let mut plan = PlanIr::new();
  let node = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 0,
    scope_id: None,
    col_li: 0..2,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: policy,
    order_li: Vec::new(),
  })))?;
  Ok(plan.with_root(node))
}

fn index_scan(policy: TierPolicy) -> Result<PlanIr, Error> {
  let mut plan = PlanIr::new();
  let node = plan.push_node(PlanNode::IndexScan(Box::new(IndexScanNode {
    table_id: TableId::new(1),
    index_id: IndexId::new(3),
    schema_sig: 0,
    scope_id: None,
    col_li: 0..1,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    index_only: true,
    filter: None,
    tier_policy: policy,
    order_li: Vec::new(),
  })))?;
  Ok(plan.with_root(node))
}

const HYBRID: TierPolicy = TierPolicy {
  tier: StorageTier::Hybrid,
  write_policy: TierWritePolicy::ReadWrite,
  cold_after_sec: 60,
  cold_watermark_ts: Tso::new(77),
  cold_epoch: StorageEpoch::new(2),
};

#[test]
fn cold_table_produces_no_tikv_range_or_executor() -> Result<(), Error> {
  let cold = TierPolicy {
    tier: StorageTier::Cold,
    ..TierPolicy::HOT_ONLY
  };
  for plan in [scan(cold)?, index_scan(cold)?] {
    let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
      .split(plan.root())?;
    assert_eq!(split.scan_route, ScanRoute::ColdSegment);
    assert!(split.range_li.is_empty());
    assert!(split.exec_li.is_empty());
    assert!(split.primary_col_id_li.is_empty());
    assert!(!split.has_tikv());
  }
  Ok(())
}

#[test]
fn hot_table_keeps_the_hot_route() -> Result<(), Error> {
  let plan = scan(TierPolicy::HOT_ONLY)?;
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  assert_eq!(split.scan_route, ScanRoute::HotTiKv);
  assert!(split.has_tikv());
  Ok(())
}

#[test]
fn cold_aggregate_keeps_final_agg_local() -> Result<(), Error> {
  let cold = TierPolicy {
    tier: StorageTier::Cold,
    ..TierPolicy::HOT_ONLY
  };
  let mut plan = scan(cold)?;
  let scan_id = plan.root();
  let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: scan_id,
    group_li: 0..0,
    agg_li: 0..1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let plan = plan.with_root(agg);
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  assert_eq!(split.scan_route, ScanRoute::ColdSegment);
  assert!(split.exec_li.is_empty());
  assert!(split.range_li.is_empty());
  assert!(split.has_local(|local| matches!(local, LocalExec::FinalAgg)));
  Ok(())
}

#[test]
fn hybrid_table_carries_its_watermark() -> Result<(), Error> {
  let plan = scan(HYBRID)?;
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())?;
  assert_eq!(
    split.scan_route,
    ScanRoute::HybridUnion {
      cold_watermark_ts: Tso::new(77)
    }
  );
  Ok(())
}
