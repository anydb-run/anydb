//! A read-only transaction never allocates its write overlay.

use std::error::Error as StdError;

use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{SqlTxn, SqlTxnCfg};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn StdError>>;
type TxnResult = Result<SqlTxn<MockTiKvClient>, Box<dyn StdError>>;

async fn begin(cluster: &MockCluster) -> TxnResult {
  let codec = cluster.codec("anydb")?;
  Ok(
    SqlTxn::begin(
      MockTiKvClient::new(cluster.clone(), codec),
      SqlTxnCfg::new(),
    )
    .await?,
  )
}

#[test]
fn read_only_short_txn_keeps_overlay_lazy() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster).await?;
    assert!(txn.overlay().is_none());
    assert_eq!(txn.get(b"missing").await?, None);
    assert!(txn.overlay().is_none());
    assert!(txn.scan(b"a", b"z", 16).await?.is_empty());
    assert!(txn.overlay().is_none());
    txn.commit().await?;
    assert!(txn.overlay().is_none());
    Ok::<(), Box<dyn StdError>>(())
  })?;
  Ok(())
}

#[test]
fn read_only_savepoint_cycle_keeps_overlay_lazy() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster).await?;
    txn.savepoint("s1")?;
    assert!(txn.overlay().is_none());
    txn.release_savepoint("s1")?;
    assert!(txn.overlay().is_none());
    txn.savepoint("s2")?;
    txn.rollback_to_savepoint("s2").await?;
    assert!(txn.overlay().is_none());
    txn.commit().await?;
    assert!(txn.overlay().is_none());
    Ok::<(), Box<dyn StdError>>(())
  })?;
  Ok(())
}
