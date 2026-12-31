//! Key-range-scoped subscriptions filter out writes outside the observed range.

use std::error;

use anydb_base::Tso;
use anydb_catalog::{table_boundary, table_prefix_with};
use anydb_cdc::{CdcPipeline, PipelineCfg};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_type::EngineId;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn row_key(table: i64, handle: &[u8]) -> Vec<u8> {
  let mut key = table_prefix_with(table, handle.len());
  key.extend_from_slice(handle);
  key
}

#[test]
fn key_range_delivers_system_row_and_drops_user_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = cluster.scoped_by_name("anydb")?;
    let sys_key = row_key(1, b"meta");
    let user_key = row_key(1024, b"row");

    let mut txn = store.begin(None).await?;
    let fence_li = [store.shard_fence(&sys_key)?, store.shard_fence(&user_key)?];
    txn.put(sys_key.clone(), b"sys".to_vec())?;
    txn.put(user_key.clone(), b"user".to_vec())?;
    txn.commit(&fence_li, None).await?;

    let cfg = PipelineCfg::new(EngineId::PG, Tso::ZERO)
      .with_key_range(table_boundary(1), table_boundary(2));
    let mut pipeline = CdcPipeline::new(cluster.store(), store.codec().clone(), cfg);
    let batch = pipeline.poll().await?;
    assert!(batch.change_li.iter().any(|change| change.key == sys_key));
    assert!(!batch.change_li.iter().any(|change| change.key == user_key));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn disjoint_range_drops_the_gap_inside_one_source_span() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = cluster.scoped_by_name("anydb")?;
    let low = row_key(1, b"low");
    let gap = row_key(2, b"gap");
    let high = row_key(3, b"high");

    let mut txn = store.begin(None).await?;
    let fence_li = [
      store.shard_fence(&low)?,
      store.shard_fence(&gap)?,
      store.shard_fence(&high)?,
    ];
    txn.put(low.clone(), b"1".to_vec())?;
    txn.put(gap.clone(), b"2".to_vec())?;
    txn.put(high.clone(), b"3".to_vec())?;
    txn.commit(&fence_li, None).await?;

    let cfg = PipelineCfg::new(EngineId::PG, Tso::ZERO)
      .with_key_range(table_boundary(1), table_boundary(2))
      .with_key_range(table_boundary(3), table_boundary(4));
    let mut pipeline = CdcPipeline::new(cluster.store(), store.codec().clone(), cfg);
    let mut key_li = Vec::new();
    loop {
      let batch = pipeline.poll().await?;
      if batch.is_empty() {
        break;
      }
      key_li.extend(batch.change_li.into_iter().map(|change| change.key));
    }
    assert!(key_li.contains(&low));
    assert!(key_li.contains(&high));
    assert!(!key_li.contains(&gap));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
