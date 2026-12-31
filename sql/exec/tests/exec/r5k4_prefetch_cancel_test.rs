//! `ctx.race` cancellation coverage for storage scan execution.

use core::future::Future;
use std::{cell::Cell, error, future::pending, rc::Rc};

use anydb_base::TimeoutBudget;
use anydb_exec::{Error, ExecContext, PhysExec, ScanExec, TableScanExec};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{SqlTxn, SqlTxnCfg, SqlTxnOwner, TableStore};
use hio::{MockRuntime, yield_now};
use hio_sync::AbortSource;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Default)]
struct Stats {
  active: Cell<usize>,
  started: Cell<usize>,
}

struct ActiveGuard {
  stats: Rc<Stats>,
}

impl Drop for ActiveGuard {
  fn drop(&mut self) {
    self
      .stats
      .active
      .set(self.stats.active.get().saturating_sub(1));
  }
}

struct BlockingTxn {
  inner: ScopedMemKvTxn,
  stats: Rc<Stats>,
}

impl KvTxn for BlockingTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  fn get(
    &self,
    key: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Option<Vec<u8>>>> {
    self.inner.get(key, deadline)
  }

  fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<Option<Vec<u8>>>>> {
    self.inner.batch_get(key_li, deadline)
  }

  async fn scan(&self, _range: &KeyRange, _deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self
      .stats
      .active
      .set(self.stats.active.get().saturating_add(1));
    self
      .stats
      .started
      .set(self.stats.started.get().saturating_add(1));
    let _guard = ActiveGuard {
      stats: Rc::clone(&self.stats),
    };
    pending::<KvResult<Vec<KvPair>>>().await
  }

  async fn scan_into(
    &self,
    _range: &KeyRange,
    _out: &mut KvBatch,
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self
      .stats
      .active
      .set(self.stats.active.get().saturating_add(1));
    self
      .stats
      .started
      .set(self.stats.started.get().saturating_add(1));
    let _guard = ActiveGuard {
      stats: Rc::clone(&self.stats),
    };
    pending::<KvResult<ScanStatus>>().await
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

  fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<()>> {
    self.inner.lock_keys(key_li, mode, wait, deadline)
  }

  fn unlock_keys(&mut self, key_li: &[&[u8]]) -> impl Future<Output = KvResult<()>> {
    self.inner.unlock_keys(key_li)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<CommitRes>> {
    self.inner.commit(fence_li, deadline)
  }

  fn rollback(self) -> impl Future<Output = KvResult<()>> {
    self.inner.rollback()
  }
}

#[derive(Clone)]
struct BlockingStore {
  inner: ScopedMemKvStore,
  stats: Rc<Stats>,
}

impl KvStore for BlockingStore {
  type Txn = BlockingTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Option<Vec<u8>>>> {
    self.inner.get(key, read_ts, deadline)
  }

  fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Option<VersionedVal>>> {
    self.inner.get_versioned(key, read_ts, deadline)
  }

  fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<Option<Vec<u8>>>>> {
    self.inner.batch_get(key_li, read_ts, deadline)
  }

  fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<KvPair>>> {
    self.inner.scan(range, read_ts, deadline)
  }

  fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<ScanStatus>> {
    self.inner.scan_into(range, read_ts, out, deadline)
  }

  fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<HlcTs>> {
    self.inner.write_batch(fence_li, item_li, deadline)
  }

  fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<u64>> {
    self.inner.delete_range(fence_li, start, end, deadline)
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    let inner = self.inner.begin(deadline).await?;
    Ok(BlockingTxn {
      inner,
      stats: Rc::clone(&self.stats),
    })
  }
}

#[test]
fn ctx_race_cancel_aborts_blocked_scan_future() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let stats = Rc::new(Stats::default());
    let backend = BlockingStore {
      inner: cluster.scoped_by_name("anydb")?,
      stats: Rc::clone(&stats),
    };
    let txn = SqlTxnOwner::new(SqlTxn::begin(backend, SqlTxnCfg::new()).await?);
    let store = TableStore::new(super::table_meta(), anydb_base::ColId::new(1))?;
    let scan = TableScanExec::new(store, txn.handle(), Vec::new(), Vec::new());
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Table(scan)));
    let source = Rc::new(AbortSource::new());
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, BlockingStore>::new_in(TimeoutBudget::empty())
        .with_abort(source.token());
    let abort_task = Rc::clone(&source);
    let wait_stats = Rc::clone(&stats);
    hio::spawn_local(async move {
      for _ in 0..256 {
        if wait_stats.started.get() >= 1 {
          break;
        }
        yield_now().await;
      }
      abort_task.abort();
    })
    .detach();

    let err = exec
      .next_chunk(&mut ctx)
      .await
      .err()
      .ok_or("cancelled scan must return an error")?;
    assert_eq!(err.sqlstate(), "57014");
    assert_eq!(stats.started.get(), 1);
    for _ in 0..8 {
      yield_now().await;
    }
    assert!(matches!(err, Error::Canceled));
    assert_eq!(stats.active.get(), 0, "ctx.race leaked scan future");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
