//! Disjoint control-plane range filtering over shared `MemKvStore` CDC feed.

use std::error;

use anydb_base::{EngineKind, Tso};
use anydb_cdc::{CdcPipeline, PipelineCfg};
use anydb_kv_mock::spi::MockKvCluster;
use anydb_kv_spi::{KvStore, KvTxn};
use anydb_tuple::encode_i64;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn row_key(table: i64, handle: &[u8]) -> Vec<u8> {
  let mut key = vec![b't'];
  key.extend_from_slice(&encode_i64(table));
  key.extend_from_slice(b"_r");
  key.extend_from_slice(handle);
  key
}

fn table_boundary(table: i64) -> Vec<u8> {
  let mut key = vec![b't'];
  key.extend_from_slice(&encode_i64(table));
  key
}

#[test]
fn r9k13c_disjoint_ranges_filter_control_plane_gaps() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let codec = cluster.codec("anydb")?;
    let store = cluster.store();
    let low = row_key(1, b"low");
    let gap = row_key(2, b"gap");
    let high = row_key(3, b"high");

    let mut txn = store.begin(None).await?;
    txn.put(codec.pack_key(&low), b"1".to_vec())?;
    txn.put(codec.pack_key(&gap), b"2".to_vec())?;
    txn.put(codec.pack_key(&high), b"3".to_vec())?;
    txn.commit(None).await?;

    let cfg = PipelineCfg::new(EngineKind::Pg, Tso::ZERO)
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
  })?;
  Ok(())
}
