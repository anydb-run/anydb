//! Runs one optimistic transaction against the in-memory TiKV simulator.

use std::error::Error;

use anydb_base::TimeoutBudget;
use anydb_kv::{MockCluster, MockTxn, TxnCfg};
use hio::MockRuntime;

fn main() -> Result<(), Box<dyn Error>> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut txn = MockTxn::begin(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    txn.put(b"row", b"value")?;
    txn.commit().await?;

    let reader = MockTxn::begin(cluster, codec, TxnCfg::new(), TimeoutBudget::empty()).await?;
    assert_eq!(reader.get(b"row").await?, Some(b"value".to_vec()));
    Ok::<(), anydb_kv::KvError>(())
  })?;
  Ok(())
}
