#![cfg(feature = "role-sql")]
//! Regression tests for R3L10_05 (`org_destroy_resume` bounded retire task scan on 500 tasks).

use core::cell::Cell;
use std::{error, rc::Rc, time::Duration};

use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_net::Shutdown;
use anydb_pg_engine::EngineCtx;
use anydb_rel_sys::TenantRetireTaskRow;
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_rel::{RelRow, RelScan, RelTxn, RowBatch, RowRange, ShardKey};
use anydb_spi_tenant::TenantDestroySpi;
use anydb_spi_type::{DatabaseId, DeadlineMs, EngineMask, Epoch, HlcTs, SchemaId, TenantId};
use anydb_srv::server::pg::resume_org_destroy_loop;
use anydb_tenant::TenantPlane;
use hio::Runtime;
use hio_exec::timeout;

type TestResult = Result<(), Box<dyn error::Error>>;

const EXPECTED_PAGE_LIMIT: usize = 64;
const TOTAL_RETIRE_TASKS: usize = 500;

#[derive(Default)]
struct ScanStats {
  scan_cnt: Cell<usize>,
  page_64_retire_scans: Cell<usize>,
  max_limit: Cell<usize>,
  max_batch_items: Cell<usize>,
}

impl ScanStats {
  fn reset(&self) {
    self.scan_cnt.set(0);
    self.page_64_retire_scans.set(0);
    self.max_limit.set(0);
    self.max_batch_items.set(0);
  }

  fn record(&self, range: &KeyRange, items: usize) {
    self.scan_cnt.set(self.scan_cnt.get() + 1);
    if range.limit > self.max_limit.get() {
      self.max_limit.set(range.limit);
    }
    if items > self.max_batch_items.get() {
      self.max_batch_items.set(items);
    }
    let table_bytes = TenantRetireTaskRow::TABLE.get().to_be_bytes();
    let is_retire_table = range
      .start
      .windows(table_bytes.len())
      .any(|w| w == table_bytes);
    if is_retire_table && range.limit == EXPECTED_PAGE_LIMIT {
      self
        .page_64_retire_scans
        .set(self.page_64_retire_scans.get() + 1);
    }
  }
}

#[derive(Clone)]
struct CountingKvStore {
  inner: ScopedMemKvStore,
  stats: Rc<ScanStats>,
}

impl CountingKvStore {
  fn new(inner: ScopedMemKvStore) -> Self {
    Self {
      inner,
      stats: Rc::new(ScanStats::default()),
    }
  }
}

struct CountingKvTxn<T> {
  inner: T,
  stats: Rc<ScanStats>,
}

impl<T: KvTxn> KvTxn for CountingKvTxn<T> {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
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
    let pairs = self.inner.scan(range, deadline).await?;
    self.stats.record(range, pairs.len());
    Ok(pairs)
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    let status = self.inner.scan_into(range, out, deadline).await?;
    self.stats.record(range, out.len());
    Ok(status)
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

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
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

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for CountingKvStore {
  type Txn = CountingKvTxn<<ScopedMemKvStore as KvStore>::Txn>;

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
    let pairs = self.inner.scan(range, read_ts, deadline).await?;
    self.stats.record(range, pairs.len());
    Ok(pairs)
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    let status = self.inner.scan_into(range, read_ts, out, deadline).await?;
    self.stats.record(range, out.len());
    Ok(status)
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
    let inner = self.inner.begin(deadline).await?;
    Ok(CountingKvTxn {
      inner,
      stats: Rc::clone(&self.stats),
    })
  }
}

async fn count_pending_retire_rows(plane: &TenantPlane<CountingKvStore>) -> Result<usize, String> {
  let txn = plane
    .rel()
    .begin(
      TenantId::ROOT,
      DatabaseId::new(0),
      SchemaId::new(0),
      TenantRetireTaskRow::TABLE,
    )
    .await
    .map_err(|err| err.to_string())?;
  let shard = ShardKey::from_u64(TenantId::ROOT.get());
  let mut scan = txn
    .scan(
      TenantRetireTaskRow::TABLE,
      &RowRange::all_in_shard(shard, TOTAL_RETIRE_TASKS + 16),
    )
    .await
    .map_err(|err| err.to_string())?;
  let mut batch = RowBatch::new();
  let mut total = 0usize;
  while let Ok(cnt) = scan.next_batch(&mut batch, 64).await {
    if cnt == 0 {
      break;
    }
    total += cnt;
  }
  let _ = txn.rollback().await;
  Ok(total)
}

#[test]
fn resume_loop_scans_five_hundred_retire_tasks_in_bounded_pages() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let scoped = cluster.scoped_by_name("anydb")?;
    let kv = CountingKvStore::new(scoped);
    let stats = Rc::clone(&kv.stats);
    let plane = TenantPlane::new(kv.clone())?;
    let _root = plane.bootstrap_root(EngineMask::ALL).await?;

    let mut tenant_li = Vec::with_capacity(TOTAL_RETIRE_TASKS);
    for idx in 0..TOTAL_RETIRE_TASKS {
      let row = plane
        .create_tenant(
          TenantId::ROOT,
          TenantId::ROOT,
          &format!("retire-{idx:04}"),
          None,
        )
        .await?;
      let tid = TenantId::new(row.tenant_id).ok_or("bad tenant id")?;
      let _ = plane.prepare_tenant_destroy(tid, None).await?;
      tenant_li.push(tid);
    }
    assert_eq!(count_pending_retire_rows(&plane).await?, TOTAL_RETIRE_TASKS);

    stats.reset();
    let stop = Shutdown::new();
    let loop_plane = TenantPlane::new(kv)?;
    timeout(
      Duration::from_secs(30),
      resume_org_destroy_loop(
        loop_plane,
        None::<Rc<EngineCtx<CountingKvStore, TenantPlane<CountingKvStore>>>>,
        &stop,
        Duration::from_millis(1),
        Duration::from_millis(5),
      ),
    )
    .await
    .map_err(|_| "resume loop timed out")?;

    assert!(
      stats.max_limit.get() < usize::MAX && stats.max_limit.get() <= 256,
      "scan limit must stay bounded without usize::MAX, observed {}",
      stats.max_limit.get()
    );
    assert!(
      stats.page_64_retire_scans.get() >= 8,
      "500 retire tasks must paginate across >= 8 bounded 64-row passes, observed {}",
      stats.page_64_retire_scans.get()
    );
    assert_eq!(count_pending_retire_rows(&plane).await?, 0);
    for tid in tenant_li {
      assert_eq!(plane.load_tenant(tid).await?.map(|r| r.tenant_id), None);
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
