//! Bounded retire queue paging and marker-only enqueue regression tests.

use std::error::Error;

use anydb_rel_sys::TenantRetireTaskRow;
use anydb_spi_rel::{RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowRange, ShardKey};
use anydb_spi_tenant::EngineHub;
use anydb_spi_type::{DatabaseId, EngineMask, SchemaId, TenantId};
use anydb_tenant::TenantPlane;

use crate::helpers::{HookKvStore, block_on};

type Plane = TenantPlane<HookKvStore>;
type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const PAGE_LIMIT: usize = 256;

async fn seed_tasks(plane: &Plane, count: usize) -> TestResult {
  let mut txn = plane
    .rel()
    .begin(
      TenantId::ROOT,
      DatabaseId::new(0),
      SchemaId::new(0),
      TenantRetireTaskRow::TABLE,
    )
    .await?;
  for index in 0..count {
    let task = TenantRetireTaskRow {
      root_id: TenantId::ROOT.get(),
      task_id: u64::try_from(index + 1)?,
      tenant_id: 100_000 + u64::try_from(index)?,
      phase: 1,
      cursor: Vec::new(),
      created_ms: 1,
    };
    TenantRetireTaskRow::put(&mut txn, &task).await?;
  }
  txn.commit().await?;
  Ok(())
}

async fn retire_task_count(plane: &Plane) -> TestResult<usize> {
  let txn = plane
    .rel()
    .begin(
      TenantId::ROOT,
      DatabaseId::new(0),
      SchemaId::new(0),
      TenantRetireTaskRow::TABLE,
    )
    .await?;
  let range = RowRange::all_in_shard(ShardKey::from_u64(TenantId::ROOT.get()), 1_024);
  let mut scan = txn.scan(TenantRetireTaskRow::TABLE, &range).await?;
  let mut batch = RowBatch::new();
  let mut count = 0usize;
  while scan.next_batch(&mut batch, 1_024).await? > 0 {
    count = count.saturating_add(batch.len());
  }
  txn.rollback().await?;
  Ok(count)
}

#[test]
fn gv3_31_drain_pages_bounded_retire_task_scans() -> TestResult {
  block_on(Box::pin(async {
    const N: usize = 1_000;
    let kv = HookKvStore::new();
    let plane = TenantPlane::new(kv.clone())?;
    plane.bootstrap_root(EngineMask::ALL).await?;
    seed_tasks(&plane, N).await?;
    kv.state.reset_counters();
    let steps = plane.drain_retire_with_hub(&EngineHub::empty()).await?;
    let scanned = kv.state.retire_task_scan_rows.get();
    let peak = kv.state.max_retire_task_scan_rows.get();
    assert!(steps > 0, "expected retirement progress");
    assert!(
      scanned <= 2 * N,
      "retire scan rows {scanned} exceeded bound {}",
      2 * N
    );
    assert!(
      peak <= PAGE_LIMIT,
      "retire scan peak rows {peak} exceeded page limit {PAGE_LIMIT}"
    );
    assert_eq!(retire_task_count(&plane).await?, 0);
    Ok(())
  }))
}

#[test]
fn gv3_31_enqueue_retire_task_does_not_scan_retire_tasks() -> TestResult {
  block_on(Box::pin(async {
    let kv = HookKvStore::new();
    let plane = TenantPlane::new(kv.clone())?;
    plane.bootstrap_root(EngineMask::ALL).await?;
    let row = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "gv3-31", None)
      .await?;
    let target = TenantId::new(row.tenant_id).ok_or("invalid tenant id")?;
    kv.state.reset_counters();
    assert!(!plane.delete_tenant(TenantId::ROOT, target, true).await?);
    assert_eq!(kv.state.retire_task_scan_rows.get(), 0);
    Ok(())
  }))
}
