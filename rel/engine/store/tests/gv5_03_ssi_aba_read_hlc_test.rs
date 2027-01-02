//! Regression tests for GV5_03: SSI read-set validation uses `KeyVersion`
//! (catching ABA mutations back to identical bytes) and `read_snapshot_hlc`
//! consistently across `lock_read_set`, `read_conflict`, and `validate_lock_li`.

use std::{cell::RefCell, rc::Rc};

use anydb_base::{LockStrength, LockWait, hlc_to_tso_u64, tso_to_hlc_u64};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvPair, KvResult, KvStore, ScanStatus, ShardFence, VersionedVal, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use anydb_store::{Error, IsolationLevel, SqlTxn, SqlTxnCfg};
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Error>;

async fn begin_store(
  cluster: &MockKvCluster,
  cfg: SqlTxnCfg,
) -> Result<SqlTxn<ScopedMemKvStore>, Error> {
  let store = cluster.scoped_by_name("anydb")?;
  SqlTxn::begin(store, cfg).await
}

#[test]
fn gv5_03_ssi_read_write_rejects_aba_same_value_bytes() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut seed = begin_store(&cluster, SqlTxnCfg::new()).await?;
    seed.put(b"k1", b"V1")?;
    seed.put(b"k2", b"init")?;
    seed.commit().await?;

    let ssi_cfg = SqlTxnCfg::new()
      .optimistic()
      .with_isolation(IsolationLevel::Serializable);

    // T1 reads k1 = V1.
    let mut t1 = begin_store(&cluster, ssi_cfg.clone()).await?;
    assert_eq!(t1.get(b"k1").await?, Some(b"V1".to_vec()));

    // T2 updates k1 = V2 and commits.
    let mut t2 = begin_store(&cluster, ssi_cfg.clone()).await?;
    t2.put(b"k1", b"V2")?;
    t2.commit().await?;

    // T3 reads T2's V2, writes k1 back to V1 (ABA) plus k2, and commits.
    let mut t3 = begin_store(&cluster, ssi_cfg).await?;
    assert_eq!(t3.get(b"k1").await?, Some(b"V2".to_vec()));
    t3.put(b"k1", b"V1")?;
    t3.put(b"k2", b"from-t3")?;
    t3.commit().await?;

    // T1 writes another key and attempts to commit; KeyVersion changed despite V1 == V1.
    t1.put(b"k_other", b"from-t1")?;
    let err = t1
      .commit()
      .await
      .err()
      .ok_or(Error::Unsupported("ABA read-write must abort"))?;
    assert_eq!(err.sqlstate(), "40001");
    assert!(
      matches!(err, Error::Serialization("read set changed")),
      "unexpected error: {err:?}"
    );
    Ok(())
  }))
}

#[test]
fn gv5_03_ssi_read_only_rejects_aba_same_value_bytes() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut seed = begin_store(&cluster, SqlTxnCfg::new()).await?;
    seed.put(b"k1", b"V1")?;
    seed.commit().await?;

    let ssi_cfg = SqlTxnCfg::new()
      .optimistic()
      .with_isolation(IsolationLevel::Serializable);

    let mut t1 = begin_store(&cluster, ssi_cfg.clone()).await?;
    assert_eq!(t1.get(b"k1").await?, Some(b"V1".to_vec()));

    let mut t2 = begin_store(&cluster, ssi_cfg.clone()).await?;
    t2.put(b"k1", b"V2")?;
    t2.commit().await?;

    let mut t3 = begin_store(&cluster, ssi_cfg).await?;
    t3.put(b"k1", b"V1")?;
    t3.commit().await?;

    // Read-only commit still validates `read_conflict` before finishing.
    let err = t1
      .commit()
      .await
      .err()
      .ok_or(Error::Unsupported("ABA read-only commit must abort"))?;
    assert_eq!(err.sqlstate(), "40001");
    assert!(
      matches!(err, Error::Serialization("read set changed")),
      "unexpected error: {err:?}"
    );
    Ok(())
  }))
}

#[test]
fn gv5_03_pessimistic_lock_rejects_aba_newer_commit() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut seed = begin_store(&cluster, SqlTxnCfg::new()).await?;
    seed.put(b"k1", b"V1")?;
    seed.commit().await?;

    let pess_cfg = SqlTxnCfg::new()
      .pessimistic()
      .with_isolation(IsolationLevel::Serializable);
    let mut t1 = begin_store(&cluster, pess_cfg.clone()).await?;

    let mut t2 = begin_store(&cluster, pess_cfg.clone()).await?;
    t2.put(b"k1", b"V2")?;
    t2.commit().await?;

    let mut t3 = begin_store(&cluster, pess_cfg).await?;
    t3.put(b"k1", b"V1")?;
    t3.commit().await?;

    let err = t1
      .lock_key_li(&[b"k1".to_vec()], LockStrength::Update, LockWait::NoWait)
      .await
      .err()
      .ok_or(Error::Unsupported("pessimistic lock must reject ABA"))?;
    assert_eq!(err.sqlstate(), "40001");
    assert!(
      matches!(
        err,
        Error::Serialization("pessimistic lock observed a newer commit")
      ),
      "unexpected error: {err:?}"
    );
    t1.rollback().await?;
    Ok(())
  }))
}

#[derive(Clone)]
struct RecordingKvStore {
  inner: ScopedMemKvStore,
  versioned_read_ts: Rc<RefCell<Vec<Option<HlcTs>>>>,
}

impl KvStore for RecordingKvStore {
  type Txn = <ScopedMemKvStore as KvStore>::Txn;

  fn epoch(&self) -> Epoch {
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
    self.versioned_read_ts.borrow_mut().push(read_ts);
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
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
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

#[test]
fn gv5_03_snapshot_ts_override_uses_read_hlc_across_read_and_ssi_validation() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| Error::Unsupported("mock runtime"))?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut seed = begin_store(&cluster, SqlTxnCfg::new()).await?;
    seed.put(b"k1", b"V1")?;
    let seed_out = seed.commit().await?;
    let snap_ts = seed_out.commit_ts;
    let snap_hlc = tso_to_hlc_u64(snap_ts);

    // Advance k1 to V2 after `snap_ts`.
    let mut updater = begin_store(&cluster, SqlTxnCfg::new()).await?;
    updater.put(b"k1", b"V2")?;
    let upd_out = updater.commit().await?;
    assert!(upd_out.commit_ts > snap_ts);

    let recorded = Rc::new(RefCell::new(Vec::new()));
    let store = RecordingKvStore {
      inner: cluster.scoped_by_name("anydb")?,
      versioned_read_ts: Rc::clone(&recorded),
    };
    let cfg = SqlTxnCfg::new()
      .optimistic()
      .with_isolation(IsolationLevel::Serializable)
      .with_snapshot_ts(snap_ts);
    let mut t1 = SqlTxn::begin(store, cfg).await?;
    assert_eq!(hlc_to_tso_u64(snap_hlc)?, snap_ts);

    // T1 reads V1 from `read_hlc = snap_hlc`, writes k2, and commits.
    assert_eq!(t1.get(b"k1").await?, Some(b"V1".to_vec()));
    t1.put(b"k2", b"t1")?;
    let err = t1
      .commit()
      .await
      .err()
      .ok_or(Error::Unsupported("stale snapshot write must abort"))?;
    assert_eq!(err.sqlstate(), "40001");
    assert!(
      matches!(err, Error::Serialization("read set changed")),
      "unexpected error: {err:?}"
    );
    let ts_log = recorded.borrow();
    assert!(
      ts_log.contains(&Some(snap_hlc)),
      "SSI validation must probe exact read_hlc ({snap_hlc:?}), got {ts_log:?}"
    );
    assert!(
      ts_log.contains(&None),
      "SSI validation must probe LATEST alongside read_hlc, got {ts_log:?}"
    );
    Ok(())
  }))
}
