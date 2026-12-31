//! GV4_26 acceptance coverage: DROP TABLE queue drains after the safe point clears.

use anydb_base::{ColId, TimeoutBudget, Tso};
use anydb_catalog::TableMeta;
use anydb_cdc::tso_to_hlc;
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlExecutor, GcQueue, load_table, table_range};
use anydb_index::Handle;
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_type::KeyspaceCodec;
use anydb_store::TableStore;
use hio::MockRuntime;

use super::common::{
  DB_ID, SCHEMA_ID, TestCluster, TestResult, abort_token, advance_gc, backend, begin, drained,
  row_n, seed_parent, table_meta,
};

async fn fill_rows(cluster: &TestCluster, meta: &TableMeta, count: i64) -> TestResult<Vec<u8>> {
  let store = TableStore::new(meta.clone(), ColId::new(1))?;
  let mut txn = begin(cluster).await?;
  for handle in 0..count {
    store.insert(&mut txn, &Handle::Int(handle), &row_n(handle, "row"))?;
  }
  txn.commit().await?;
  Ok(store.row_key(&Handle::Int(0)))
}

async fn table_visible(
  cluster: &TestCluster,
  codec: &KeyspaceCodec,
  phys: i64,
  ts: u64,
) -> TestResult<bool> {
  let (start, end) = table_range(phys);
  let (physical_start, physical_end) = codec.pack_range(&start, &end);
  let read_ts = (ts != u64::MAX).then(|| tso_to_hlc(Tso::new(ts)));
  let rows = cluster
    .mem_store()
    .scan(
      &KeyRange::forward(physical_start, physical_end, usize::MAX),
      read_ts,
      None,
    )
    .await?;
  Ok(!rows.is_empty())
}

#[test]
fn gv4_26_drop_table_drains_after_safe_point_and_cleans_physical_keyspace() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let codec = cluster.codec("anydb")?;
    let budget = TimeoutBudget::empty();
    let mut executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let meta = table_meta(1, 10, 4351);
    executor.create_table(&meta, budget).await?;
    let old_key = fill_rows(&cluster, &meta, 1_025).await?;
    let old_physical = codec.pack_key(&old_key);
    let before = cluster
      .get_value(&old_physical, u64::MAX)
      .await?
      .ok_or("missing seeded row before drop")?;
    assert!(!before.is_empty());
    assert!(table_visible(&cluster, &codec, 4351, u64::MAX).await?);

    let drop = executor.drop_table(&meta, budget).await?;
    let task_id = drop.gc_task_id.ok_or("drop_table must queue a GC task")?;
    assert_ne!(task_id, 0);
    assert_eq!(executor.gc_pending_li(budget).await?.len(), 1);
    assert!(
      load_table(&backend(&cluster)?, 1, DB_ID, SCHEMA_ID, 10, budget)
        .await?
        .is_none()
    );
    assert!(table_visible(&cluster, &codec, 4351, u64::MAX).await?);

    let abort = abort_token();
    let early = advance_gc(&cluster, &codec, drop.commit_ts.saturating_sub(1), &abort).await?;
    let kv = backend(&cluster)?;
    let mut early_queue = GcQueue::new();
    assert_eq!(
      drained(&mut early_queue, &codec, &cluster, &kv, early, &abort).await?,
      0
    );
    assert!(table_visible(&cluster, &codec, 4351, u64::MAX).await?);
    assert_eq!(executor.gc_pending_li(budget).await?.len(), 1);

    let safe = advance_gc(&cluster, &codec, drop.commit_ts, &abort).await?;
    assert_eq!(
      drained(executor.gc_mut(), &codec, &cluster, &kv, safe, &abort).await?,
      1
    );
    assert!(!table_visible(&cluster, &codec, 4351, u64::MAX).await?);
    assert!(cluster.get_value(&old_physical, u64::MAX).await?.is_none());
    assert_eq!(cluster.destroy_li().len(), 1);
    let (start, end) = table_range(4351);
    assert_eq!(
      cluster.destroy_li()[0],
      (codec.pack_key(&start), codec.pack_key(&end))
    );
    assert!(GcQueue::new().pending_li(&kv, budget).await?.is_empty());
    assert!(executor.gc_pending_li(budget).await?.is_empty());
    Ok(())
  }))
}
