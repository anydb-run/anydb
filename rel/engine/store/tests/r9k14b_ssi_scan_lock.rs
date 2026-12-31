//! Serializable commit surfaces `scan_lock` failures (`0_base_r9k14b`).

use std::{cell::Cell, rc::Rc};

use anydb_base::{ColId, OwnedDatum};
use anydb_catalog::FIRST_NORMAL_TXID;
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, ScanStatus, ShardFence, VersionedVal,
  WriteItem,
};
use anydb_spi_type::DeadlineMs;
use anydb_store::{Error, IsolationLevel, SqlTxn, SqlTxnCfg, TableStore};
use hio::MockRuntime;
use hlc_clock::HlcTs;

mod support;

use support::{TestResult, begin, table_meta};

#[derive(Clone)]
struct FailSsiScanStore {
  inner: ScopedMemKvStore,
  fail_ssi_scan: Rc<Cell<bool>>,
}

impl KvStore for FailSsiScanStore {
  type Txn = <ScopedMemKvStore as KvStore>::Txn;

  fn epoch(&self) -> anydb_spi_type::Epoch {
    self.inner.epoch()
  }
  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }
  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }
  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }
  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }
  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    if self.fail_ssi_scan.get() && read_ts.is_some() {
      return Err(KvErr::Unavailable("range validation scan failed".into()));
    }
    self.inner.scan(range, read_ts, deadline).await
  }
  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if self.fail_ssi_scan.get() && read_ts.is_some() {
      return Err(KvErr::Unavailable("range validation scan failed".into()));
    }
    self.inner.scan_into(range, read_ts, out, deadline).await
  }
  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }
  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }
  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    self.inner.begin(deadline).await
  }
}

fn row(id: i64, name: &str) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(id)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
  ]
}

fn serializable_cfg() -> SqlTxnCfg {
  SqlTxnCfg::new()
    .optimistic()
    .with_isolation(IsolationLevel::Serializable)
}

#[test]
fn r9k14b_unsupported_scan_lock_fails_serializable_commit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let fail_ssi_scan = Rc::new(Cell::new(false));
    let wrapped = FailSsiScanStore {
      inner: cluster.scoped_by_name("anydb")?,
      fail_ssi_scan: Rc::clone(&fail_ssi_scan),
    };
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let cfg = serializable_cfg();

    let mut reader = SqlTxn::begin(wrapped, cfg).await?;
    reader.set_write_xid(FIRST_NORMAL_TXID)?;
    let lo = Handle::Int(1).encode_handle();
    let hi = Handle::Int(11).encode_handle();
    let _ = store
      .scan_raw_dir(&mut reader, (Some(&lo), Some(&hi)), 16, false)
      .await?;

    fail_ssi_scan.set(true);
    let err = reader
      .commit()
      .await
      .err()
      .ok_or("SSI validation failure must not be swallowed")?;
    assert!(matches!(err, Error::Kv(KvErr::Unavailable(_))));
    Ok(())
  }))
}

#[test]
fn r9k14b_real_lock_conflict_still_reports_serialization() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let cfg = serializable_cfg();

    let mut setup = begin(&cluster, cfg.clone()).await?;
    store.insert(&mut setup, &Handle::Int(5), &row(5, "five"))?;
    setup.commit().await?;

    let lo = Handle::Int(1).encode_handle();
    let hi = Handle::Int(11).encode_handle();
    let mut reader = begin(&cluster, cfg.clone()).await?;
    let _ = store
      .scan_raw_dir(&mut reader, (Some(&lo), Some(&hi)), 16, false)
      .await?;

    let mut writer = begin(&cluster, cfg).await?;
    store.insert(&mut writer, &Handle::Int(6), &row(6, "six"))?;
    writer.commit().await?;

    let err = reader
      .commit()
      .await
      .err()
      .ok_or("expected lock conflict serialization failure")?;
    assert_eq!(err.sqlstate(), "40001");
    assert!(matches!(err, Error::Serialization(_)));
    Ok(())
  }))
}

#[test]
fn r9k14b_conflict_free_serializable_commit_succeeds() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let cfg = serializable_cfg();

    let lo = Handle::Int(1).encode_handle();
    let hi = Handle::Int(11).encode_handle();
    let mut reader = begin(&cluster, cfg.clone()).await?;
    let initial = store
      .scan_raw_dir(&mut reader, (Some(&lo), Some(&hi)), 16, false)
      .await?;
    assert!(initial.is_empty());

    let mut writer = begin(&cluster, cfg.clone()).await?;
    store.insert(&mut writer, &Handle::Int(20), &row(20, "twenty"))?;
    let writer_out = writer.commit().await?;
    let reader_out = reader.commit().await?;
    assert!(writer_out.commit_ts > 0);
    assert!(reader_out.commit_ts > 0);

    let mut verify = begin(&cluster, cfg).await?;
    assert!(
      store
        .scan_raw_dir(&mut verify, (Some(&lo), Some(&hi)), 16, false)
        .await?
        .is_empty()
    );
    let outside = store
      .get(
        &mut verify,
        &Handle::Int(20),
        &[ColId::new(1), ColId::new(2)],
      )
      .await?;
    assert_eq!(outside, Some(row(20, "twenty")));
    verify.rollback().await?;
    Ok(())
  }))
}
