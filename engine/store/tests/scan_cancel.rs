//! A dropped range-scan future must keep the transaction's buffered writes.
//!
//! The backend below blocks inside `scan`, so the future is cancelled while it
//! is parked in an await. The overlay is never taken out of the transaction, so
//! the buffered writes survive the cancellation and the next scan sees them.

use core::{
  cell::Cell,
  future::pending,
  task::{Context, Poll, Waker},
};
use std::{error, rc::Rc};

use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::DeadlineMs;
use anydb_store::{SqlTxn, SqlTxnCfg};
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Mock store that parks every range scan while `pend` is set.
#[derive(Clone)]
struct PendScanStore {
  inner: ScopedMemKvStore,
  pend: Rc<Cell<bool>>,
}

struct PendScanTxn {
  inner: ScopedMemKvTxn,
  pend: Rc<Cell<bool>>,
}

impl PendScanStore {
  fn new(cluster: &MockKvCluster, pend: Rc<Cell<bool>>) -> Result<Self, Box<dyn error::Error>> {
    Ok(Self {
      inner: cluster.scoped_by_name("anydb")?,
      pend,
    })
  }
}

impl KvTxn for PendScanTxn {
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
    if self.pend.get() {
      pending::<()>().await;
    }
    self.inner.scan(range, deadline).await
  }
  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if self.pend.get() {
      pending::<()>().await;
    }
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
    self.inner.rollback().await
  }
}

impl KvStore for PendScanStore {
  type Txn = PendScanTxn;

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
    if self.pend.get() {
      pending::<()>().await;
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
    if self.pend.get() {
      pending::<()>().await;
    }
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
    Ok(PendScanTxn {
      inner: self.inner.begin(deadline).await?,
      pend: Rc::clone(&self.pend),
    })
  }
}

#[test]
fn cancelled_scan_keeps_buffered_writes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let pend = Rc::new(Cell::new(true));
    let client = PendScanStore::new(&cluster, Rc::clone(&pend))?;
    let mut txn = SqlTxn::begin(client, SqlTxnCfg::new()).await?;
    txn.put(b"row-1", b"one")?;
    txn.put(b"row-2", b"two")?;

    let mut forward = Box::pin(txn.scan(b"row", b"row.", 10));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(
      matches!(forward.as_mut().poll(&mut cx), Poll::Pending),
      "the scan must park inside the backend"
    );
    drop(forward);
    let overlay = txn
      .overlay()
      .ok_or("cancellation dropped the write state")?;
    assert_eq!(overlay.len(), 2, "every buffered write must survive");

    let mut reverse = Box::pin(txn.scan_reverse(b"row", b"row.", 10));
    assert!(
      matches!(reverse.as_mut().poll(&mut cx), Poll::Pending),
      "the reverse scan must park inside the backend"
    );
    drop(reverse);
    let overlay = txn
      .overlay()
      .ok_or("cancellation dropped the write state")?;
    assert_eq!(overlay.len(), 2, "every buffered write must survive");

    pend.set(false);
    let pair_li = txn.scan(b"row", b"row.", 10).await?;
    assert_eq!(
      pair_li,
      vec![
        (b"row-1".to_vec(), b"one".to_vec()),
        (b"row-2".to_vec(), b"two".to_vec()),
      ]
    );
    let pair_li = txn.scan_reverse(b"row", b"row.", 10).await?;
    assert_eq!(
      pair_li,
      vec![
        (b"row-2".to_vec(), b"two".to_vec()),
        (b"row-1".to_vec(), b"one".to_vec()),
      ]
    );
    txn.rollback().await?;
    Ok(())
  })
}
