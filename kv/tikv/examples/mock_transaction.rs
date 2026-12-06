//! Runs one optimistic transaction against the in-memory TiKV simulator.

use anydb_base::TimeoutBudget;
use anydb_kv::{KvError, MockCluster, TiKvTxn, TxnCfg};
use hio::MockRuntime;

fn main() -> Result<(), KvError> {
  let rt = MockRuntime::new().map_err(anydb_base::Error::from)?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut txn = TiKvTxn::begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    txn.put(b"row", b"value")?;
    txn.commit().await?;

    let reader = TiKvTxn::begin_mock(cluster, codec, TxnCfg::new(), TimeoutBudget::empty()).await?;
    assert_eq!(reader.get(b"row").await?, Some(b"value".to_vec()));
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
