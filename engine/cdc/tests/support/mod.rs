//! Fixtures shared by the CDC pipeline integration tests.

use anydb_base::TimeoutBudget;
use anydb_cdc::{CdcChangeBatch, CdcPipeline, Error};
use anydb_kv::{CdcSource, KvError, TxnCfg};
use anydb_kv_mock::{MockCluster, begin_mock};
use anydb_tuple::encode_i64;

/// Builds a row key under a fixed physical table.
pub fn row_key(handle: &[u8]) -> Vec<u8> {
  let mut key = vec![b't'];
  key.extend_from_slice(&encode_i64(1024));
  key.extend_from_slice(b"_r");
  key.extend_from_slice(handle);
  key
}

/// Commits one put through a mock transaction and returns its commit ts.
pub async fn commit_put(
  cluster: &MockCluster,
  key: &[u8],
  value: &[u8],
  txn_source: u64,
) -> Result<u64, KvError> {
  let codec = cluster.codec("anydb")?;
  let mut txn = begin_mock(
    cluster.clone(),
    codec,
    TxnCfg {
      txn_source,
      ..TxnCfg::new()
    },
    TimeoutBudget::empty(),
  )
  .await?;
  txn.put(key, value)?;
  Ok(txn.commit().await?.commit_ts)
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
