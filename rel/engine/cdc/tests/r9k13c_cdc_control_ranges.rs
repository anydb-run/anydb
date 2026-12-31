//! Disjoint control-plane range filtering over shared `MemKvStore` CDC feed.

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
fn r9k13c_disjoint_ranges_filter_control_plane_gaps() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let codec = cluster.codec("anydb")?;
    let store = cluster.store();
    let low = row_key(1, b"low");
    let gap = row_key(2, b"gap");
    let high = row_key(3, b"high");

    let mut txn = store.begin(None).await?;
    let p_low = codec.pack_key(&low);
    let p_gap = codec.pack_key(&gap);
    let p_high = codec.pack_key(&high);
    let fence_li = [
      store.shard_fence(&p_low)?,
      store.shard_fence(&p_gap)?,
      store.shard_fence(&p_high)?,
    ];
    txn.put(p_low, b"1".to_vec())?;
    txn.put(p_gap, b"2".to_vec())?;
    txn.put(p_high, b"3".to_vec())?;
    txn.commit(&fence_li, None).await?;

    let cfg = PipelineCfg::new(EngineId::PG, Tso::ZERO)
      .with_key_range(table_boundary(1), table_boundary(2))
      .with_key_range(table_boundary(3), table_boundary(4));
    let mut pipeline = CdcPipeline::new(store, codec, cfg);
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
