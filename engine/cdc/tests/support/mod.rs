//! Fixtures shared by the CDC pipeline integration tests.

use anydb_base::Tso;
use anydb_catalog::table_prefix_with;
use anydb_cdc::{CdcChangeBatch, CdcPipeline, Error, hlc_to_tso};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{CdcSource, KvErr, KvStore, KvTxn};
use hlc_clock::HlcTs;

/// Builds a row key under a fixed physical table.
pub fn row_key(handle: &[u8]) -> Vec<u8> {
  let mut key = table_prefix_with(1024, handle.len());
  key.extend_from_slice(handle);
  key
}

/// Commits one put through a scoped `MemKvStore` transaction and returns its `Tso`.
pub async fn commit_put(store: &ScopedMemKvStore, key: &[u8], value: &[u8]) -> Result<Tso, KvErr> {
  let fence = store.shard_fence(key)?;
  let mut txn = store.begin(None).await?;
  txn.put(key.to_vec(), value.to_vec())?;
  let res = txn.commit(&[fence], None).await?;
  Ok(Tso::compose(res.commit_ts.physical_ms, u64::from(res.commit_ts.logical)).unwrap_or(Tso::ZERO))
}

/// Creates a `MockKvCluster` and returns its default `"anydb"` scoped store.
pub fn default_store() -> (MockKvCluster, ScopedMemKvStore) {
  let cluster = MockKvCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let store = cluster.scoped(codec);
  (cluster, store)
}

/// Converts a `KvStore` commit HLC timestamp to `Tso`.
pub fn commit_tso(ts: HlcTs) -> Tso {
  hlc_to_tso(ts).unwrap()
}

/// Drains the pipeline until it yields an empty batch.
pub async fn poll_all<S: CdcSource>(
  pipeline: &mut CdcPipeline<S>,
) -> Result<Vec<CdcChangeBatch>, Error> {
  let mut batch_li = Vec::new();
  loop {
    let batch = pipeline.poll().await?;
    let done = batch.is_empty();
    batch_li.push(batch);
    if done {
      return Ok(batch_li);
    }
  }
}
