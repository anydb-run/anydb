//! r13p13: `SqlTxn::rollback` keeps retryable state when rollback fails.

use core::cell::Cell;
use std::{error, rc::Rc};

use anydb_base::{LockStrength, LockWait};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, DeadlineMs, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode,
  LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_store::{SqlTxn, SqlTxnCfg, TxnStateTag};
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Clone)]
struct FailRollbackStore {
  inner: ScopedMemKvStore,
  fail_rollback: Rc<Cell<bool>>,
  rollback_cnt: Rc<Cell<u32>>,
}

impl FailRollbackStore {
  fn new(cluster: &MockKvCluster) -> Result<Self, Box<dyn error::Error>> {
    Ok(Self {
      inner: cluster.scoped_by_name("anydb")?,
      fail_rollback: Rc::new(Cell::new(false)),
      rollback_cnt: Rc::new(Cell::new(0)),
    })
  }
}

struct FailRollbackTxn {
  inner: ScopedMemKvTxn,
  fail_rollback: Rc<Cell<bool>>,
  rollback_cnt: Rc<Cell<u32>>,
}

impl KvTxn for FailRollbackTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(self, deadline: Option<DeadlineMs>) -> KvResult<CommitRes> {
    self.inner.commit(deadline).await
  }

  async fn commit_fenced(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.inner.commit_fenced(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self
      .rollback_cnt
      .set(self.rollback_cnt.get().saturating_add(1));
    if self.fail_rollback.get() {
      return Err(KvErr::Unavailable("injected rollback failure".into()));
    }
    self.inner.rollback().await
  }
}

impl KvStore for FailRollbackStore {
  type Txn = FailRollbackTxn;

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
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(item_li, deadline).await
  }

  async fn write_batch_fenced(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self
      .inner
      .write_batch_fenced(fence_li, item_li, deadline)
      .await
  }

  async fn delete_range(
    &self,
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self.inner.delete_range(start, end, deadline).await
  }

  async fn delete_range_fenced(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range_fenced(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(FailRollbackTxn {
      inner: self.inner.begin(deadline).await?,
      fail_rollback: Rc::clone(&self.fail_rollback),
      rollback_cnt: Rc::clone(&self.rollback_cnt),
    })
  }
}

#[test]
fn rollback_failure_keeps_txn_non_idle_until_retry_succeeds() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let client = FailRollbackStore::new(&cluster)?;
    let mut seed = SqlTxn::begin(client.clone(), SqlTxnCfg::new()).await?;
    seed.put(b"k1", b"v1")?;
    seed.commit().await?;

    let mut txn = SqlTxn::begin(client.clone(), SqlTxnCfg::new()).await?;
    let val = txn
      .get_for_update_row(b"k1", LockStrength::Update, LockWait::Block)
      .await?;
    assert_eq!(val.as_deref(), Some(b"v1".as_slice()));
    txn.notify(b"pending".to_vec())?;

    client.fail_rollback.set(true);
    let err = txn.rollback().await;
    assert!(err.is_err(), "first rollback must surface the failure");
    assert_eq!(txn.state_tag(), TxnStateTag::Failed);
    assert_eq!(txn.notice_li().len(), 1);
    assert_eq!(client.rollback_cnt.get(), 1);
    assert!(
      txn.put(b"k2", b"v2").is_err(),
      "failed rollback must not accept new mutations"
    );

    client.fail_rollback.set(false);
    txn.rollback().await?;
    assert_eq!(txn.state_tag(), TxnStateTag::Idle);
    assert!(txn.notice_li().is_empty());

    let mut other = SqlTxn::begin(client, SqlTxnCfg::new()).await?;
    let locked = other
      .get_for_update_row(b"k1", LockStrength::Update, LockWait::Block)
      .await?;
    assert_eq!(locked.as_deref(), Some(b"v1".as_slice()));
    other.rollback().await?;
    Ok(())
  })
}
