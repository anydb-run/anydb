//! Static transaction generics over the simulator client and their SSI and
//! savepoint lock-loss semantics.

use std::error;

use anydb_base::{LockStrength, LockWait};
use anydb_kv::KvClient;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{Error, IsolationLevel, SqlTxn, SqlTxnCfg, TxnStateTag};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn begin(
  cluster: &MockCluster,
  cfg: SqlTxnCfg,
) -> Result<SqlTxn<MockTiKvClient>, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  Ok(SqlTxn::begin(MockTiKvClient::new(cluster.clone(), codec), cfg).await?)
}

/// Resolves the transaction client statically for any backend.
fn assert_client<B: KvClient>(_txn: &SqlTxn<B>) {}

fn serial_cfg() -> SqlTxnCfg {
  SqlTxnCfg::new()
    .optimistic()
    .with_isolation(IsolationLevel::Serializable)
}

#[test]
fn simulator_transaction_detects_ssi_read_set_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut left = begin(&cluster, serial_cfg()).await?;
    let mut right = begin(&cluster, serial_cfg()).await?;
    assert_client(&left);
    for key in [b"row-1".as_slice(), b"row-2"] {
      left.get(key).await?;
      right.get(key).await?;
    }
    left.put(b"row-2", b"left")?;
    right.put(b"row-1", b"right")?;
    left.commit().await?;
    let err = match right.commit().await {
      Err(err) => err,
      Ok(_) => return Err("expected a serialization conflict".into()),
    };
    assert!(matches!(err, Error::Serialization(_)));
    assert_eq!(err.sqlstate(), "40001");
    Ok(())
  })
}

#[test]
fn simulator_transaction_detects_server_side_lock_loss() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let cfg = SqlTxnCfg::new().pessimistic();
    let mut owner = begin(&cluster, cfg.clone()).await?;
    let mut other = begin(&cluster, cfg).await?;
    owner
      .lock_key_li(
        &[b"outer-key".to_vec()],
        LockStrength::Update,
        LockWait::Block,
      )
      .await?;
    owner.savepoint("s")?;
    // Drop the outer lock in the authoritative server table only; the local
    // `lock_set` still believes the lock is held.
    cluster.release_lock(&codec.pack_key(b"outer-key"), owner.start_ts(), u64::MAX);
    other
      .lock_key_li(
        &[b"outer-key".to_vec()],
        LockStrength::Update,
        LockWait::Block,
      )
      .await?;
    // Re-locking the outer key is the real path that may release it again.
    let err = match owner
      .lock_key_li(
        &[b"outer-key".to_vec()],
        LockStrength::Update,
        LockWait::NoWait,
      )
      .await
    {
      Err(err) => err,
      Ok(_) => return Err("expected a lock failure".into()),
    };
    assert_eq!(err.sqlstate(), "55P03");
    let err = match owner.rollback_to_savepoint("s").await {
      Err(err) => err,
      Ok(_) => return Err("expected the lost outer lock to fail the rollback".into()),
    };
    assert!(matches!(err, Error::Serialization(_)));
    Ok(())
  })
}

#[test]
fn non_overlapping_nowait_failure_keeps_the_savepoint_rollback_active() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let cfg = SqlTxnCfg::new().pessimistic();
    let mut owner = begin(&cluster, cfg.clone()).await?;
    let mut other = begin(&cluster, cfg).await?;
    owner
      .lock_key_li(
        &[b"outer-key".to_vec()],
        LockStrength::Update,
        LockWait::Block,
      )
      .await?;
    owner.savepoint("s")?;
    other
      .lock_key_li(
        &[b"other-key".to_vec()],
        LockStrength::Update,
        LockWait::Block,
      )
      .await?;
    // A NOWAIT probe on a key that no outer depth holds cannot have released
    // the outer lock, so the savepoint must roll back and restore `Active`.
    let err = match owner
      .lock_key_li(
        &[b"other-key".to_vec()],
        LockStrength::Update,
        LockWait::NoWait,
      )
      .await
    {
      Err(err) => err,
      Ok(_) => return Err("expected a lock failure".into()),
    };
    assert_eq!(err.sqlstate(), "55P03");
    let report = owner.rollback_to_savepoint("s").await?;
    assert_eq!(report.released_lock_n, 0);
    assert_eq!(owner.state_tag(), TxnStateTag::Active);
    // The outer lock survives the failed subtransaction.
    owner
      .lock_key_li(
        &[b"outer-key".to_vec()],
        LockStrength::Update,
        LockWait::NoWait,
      )
      .await?;
    Ok(())
  })
}

#[test]
fn read_committed_ignores_own_pessimistic_lock() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut writer = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    writer.put(b"row-1", b"base")?;
    writer.commit().await?;
    let cfg = SqlTxnCfg::new()
      .pessimistic()
      .with_isolation(IsolationLevel::ReadCommitted);
    let mut txn = begin(&cluster, cfg).await?;
    txn
      .lock_key_li(&[b"row-1".to_vec()], LockStrength::Update, LockWait::Block)
      .await?;
    txn.begin_stmt_snapshot().await?;
    // The statement snapshot is newer than the transaction start timestamp, so
    // `RcCheckTs` would report the transaction's own lock as `KeyLocked`.
    assert_eq!(
      txn.get(b"row-1").await?.as_deref(),
      Some(b"base".as_slice())
    );
    txn.rollback().await?;
    Ok(())
  })
}
