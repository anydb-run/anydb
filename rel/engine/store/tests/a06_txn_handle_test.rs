//! Unique transaction owner and short-lived handle leases.
//!
//! The owner is the only lifecycle authority: committing or rolling back
//! closes the shared slot, overlapping leases report `TxnBusy`, and dropping a
//! suspended future releases its lease so the next statement can proceed.

use core::{
  cell::Cell,
  future::pending,
  mem::size_of,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::error;

use anydb_base::{SQLSTATE_ACTIVE_SQL_TXN, SQLSTATE_INTERNAL_ERROR};
use anydb_catalog::FIRST_NORMAL_TXID;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_store::{Error, SqlTxn, SqlTxnCfg, SqlTxnOwner};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

const _: () = assert!(size_of::<Error>() <= 40);

async fn begin(
  cluster: &MockKvCluster,
  cfg: SqlTxnCfg,
) -> Result<SqlTxn<ScopedMemKvStore>, Box<dyn error::Error>> {
  let store = cluster.scoped_by_name("anydb")?;
  let cfg = cfg.with_keyspace_id(store.codec().id());
  let mut txn = SqlTxn::begin(store, cfg).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

#[test]
fn unique_owner_commit_persists_write_and_closes_handles() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let owner = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let handle = owner.handle();
    let start_ts = {
      let mut lease = handle.lease()?;
      lease.put(b"commit-key", b"commit-val")?;
      lease.start_ts()
    };
    let second = handle.clone();
    let outcome = owner.commit().await?;
    assert!(outcome.commit_ts > start_ts);
    assert!(matches!(handle.lease(), Err(Error::TxnClosed)));
    assert!(matches!(second.lease(), Err(Error::TxnClosed)));

    let mut reader = begin(&cluster, SqlTxnCfg::new()).await?;
    assert_eq!(
      reader.get(b"commit-key").await?,
      Some(b"commit-val".to_vec())
    );
    reader.rollback().await?;

    assert_eq!(Error::TxnBusy.sqlstate(), SQLSTATE_INTERNAL_ERROR);
    assert_eq!(Error::TxnClosed.sqlstate(), SQLSTATE_ACTIVE_SQL_TXN);
    Ok(())
  }))
}

#[test]
fn unique_owner_rollback_discards_write_and_closes_handles() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let owner = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let handle = owner.handle();
    {
      let mut lease = handle.lease()?;
      lease.put(b"rollback-key", b"rollback-val")?;
    }
    owner.rollback().await?;
    assert!(matches!(handle.lease(), Err(Error::TxnClosed)));

    let mut reader = begin(&cluster, SqlTxnCfg::new()).await?;
    assert_eq!(reader.get(b"rollback-key").await?, None);
    reader.rollback().await?;
    Ok(())
  }))
}

#[test]
fn commit_observed_propagates_and_closes_handle() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let owner = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let handle = owner.handle();
    let start_ts = {
      let mut lease = handle.lease()?;
      lease.put(b"observed-key", b"observed-val")?;
      lease.start_ts()
    };
    let cancelled = Cell::new(false);
    let outcome = owner.commit_observed(&cancelled).await?;
    assert!(outcome.commit_ts > start_ts);
    assert!(matches!(handle.lease(), Err(Error::TxnClosed)));

    let mut reader = begin(&cluster, SqlTxnCfg::new()).await?;
    assert_eq!(
      reader.get(b"observed-key").await?,
      Some(b"observed-val".to_vec())
    );
    reader.rollback().await?;
    Ok(())
  }))
}

#[test]
fn reentrant_lease_returns_txn_busy_without_blocking() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let owner = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let handle1 = owner.handle();
    let handle2 = owner.handle();
    let lease1 = handle1.lease()?;
    assert!(matches!(handle2.lease(), Err(Error::TxnBusy)));
    assert!(matches!(owner.lease(), Err(Error::TxnBusy)));
    drop(lease1);
    {
      let lease2 = handle2.lease()?;
      drop(lease2);
    }
    owner.rollback().await?;
    Ok(())
  }))
}

#[test]
fn cancelled_future_drop_releases_lease_cleanly() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let owner = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let handle = owner.handle();
    {
      let mut suspended = pin!(async {
        let mut lease = handle.lease()?;
        lease.put(b"cancel-key", b"cancel-val")?;
        pending::<()>().await;
        Ok::<(), Error>(())
      });
      let mut cx = Context::from_waker(Waker::noop());
      assert!(matches!(suspended.as_mut().poll(&mut cx), Poll::Pending));
    }
    {
      let lease = handle.lease()?;
      drop(lease);
    }
    owner.rollback().await?;

    let mut reader = begin(&cluster, SqlTxnCfg::new()).await?;
    assert_eq!(reader.get(b"cancel-key").await?, None);
    reader.rollback().await?;
    Ok(())
  }))
}
