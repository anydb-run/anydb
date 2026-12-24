//! Simulated cluster, clock-shifted keyspace stores, and scan-abort wrappers.

use core::cell::{Cell, RefCell};
use std::{rc::Rc, time::Instant};

use anydb_base::Tso;
use anydb_cdc::{hlc_to_tso, tso_to_hlc};
use anydb_ddl::{GcBound, SafePointPlane, SafePointSet};
use anydb_mock_kv::spi::{MemKvStore, MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore,
  KvTxn, LockMode, LockWaitPolicy, ScanStatus, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{DeadlineMs, Epoch, KeyspaceCodec};
use hio_sync::{AbortSource, AbortToken};
use hlc_clock::HlcTs;

use super::TestResult;

/// Base physical clock matching the deterministic test cluster horizon.
const BASE_CLOCK_MS: u64 = 1_000_000;

/// Physical `[start, end)` range deleted by one `delete_range` call.
type DestroyInterval = (Vec<u8>, Vec<u8>);
/// Raw physical KV mutation `(key, Some(val) | None)` for cluster seeding.
type RawWritePair = (Vec<u8>, Option<Vec<u8>>);

/// Deterministic multi-keyspace cluster wrapper with clock offset, range-delete log,
/// scan telemetry, and integrated [`SafePointSet`].
#[derive(Clone)]
pub struct TestCluster {
  inner: MockKvCluster,
  safe_points: Rc<SafePointSet>,
  clock_offset_ms: Rc<Cell<u64>>,
  destroy_li: Rc<RefCell<Vec<DestroyInterval>>>,
  scan_limit_li: Rc<RefCell<Vec<usize>>>,
  commit_call_cnt: Rc<Cell<u64>>,
}

impl Default for TestCluster {
  fn default() -> Self {
    Self::new()
  }
}

impl TestCluster {
  /// Constructs a cluster rooted at `"anydb"` (`id = 1`) past `GC_LIFE_TIME_MS`.
  pub fn new() -> Self {
    Self::with_store(MemKvStore::new())
  }

  /// Constructs a cluster overriding `max_key_len` on its backing store.
  pub fn with_max_key_len(max_key_len: usize) -> Self {
    Self::with_store(MemKvStore::new().with_max_key_len(max_key_len))
  }

  fn with_store(store: MemKvStore) -> Self {
    let inner = MockKvCluster::with_store(store);
    let safe_points = Rc::new(SafePointSet::new());
    safe_points.register(1);
    Self {
      inner,
      safe_points,
      clock_offset_ms: Rc::new(Cell::new(BASE_CLOCK_MS)),
      destroy_li: Rc::new(RefCell::new(Vec::new())),
      scan_limit_li: Rc::new(RefCell::new(Vec::new())),
      commit_call_cnt: Rc::new(Cell::new(0)),
    }
  }

  /// Registers a named keyspace and its safe-point slot.
  pub fn add_keyspace(&self, name: &str) -> TestResult<KeyspaceCodec> {
    let codec = self.inner.register_keyspace(name)?;
    self.safe_points.register(codec.id().get());
    Ok(codec)
  }

  /// Returns a registered keyspace codec by name.
  pub fn codec(&self, name: &str) -> TestResult<KeyspaceCodec> {
    Ok(self.inner.codec(name)?)
  }

  /// Builds a scoped test store for `codec`.
  pub fn scoped(&self, codec: KeyspaceCodec) -> TestStore {
    TestStore {
      inner: self.inner.scoped(codec),
      clock_offset_ms: Rc::clone(&self.clock_offset_ms),
      destroy_li: Rc::clone(&self.destroy_li),
      scan_limit_li: Rc::clone(&self.scan_limit_li),
      commit_call_cnt: Rc::clone(&self.commit_call_cnt),
    }
  }

  /// Underlying physical [`MemKvStore`].
  pub fn mem_store(&self) -> MemKvStore {
    self.inner.store()
  }

  /// Advances the simulated wall clock in milliseconds.
  pub fn advance_physical_ms(&self, delta_ms: u64) {
    self
      .clock_offset_ms
      .set(self.clock_offset_ms.get().saturating_add(delta_ms));
  }

  /// Allocates one shifted TSO watermark from the store clock.
  pub async fn tso_one(&self) -> TestResult<u64> {
    let txn = self.inner.store().begin(None).await?;
    let base = txn.start_ts();
    let _ = txn.rollback().await;
    let shifted = HlcTs::new(
      base.physical_ms.saturating_add(self.clock_offset_ms.get()),
      base.logical,
    );
    Ok(hlc_to_tso(shifted)?.get())
  }

  /// Applies unconditional raw puts/deletes on physical keys in the backing store.
  pub async fn commit_write(&self, pair_li: Vec<RawWritePair>) -> TestResult<u64> {
    let items: Vec<WriteItem> = pair_li
      .into_iter()
      .map(|(key, val)| WriteItem {
        key,
        op: match val {
          Some(v) => WriteOp::Put(v),
          None => WriteOp::Delete,
        },
        cond: WriteCond::None,
      })
      .collect();
    let mut fence_li = Vec::with_capacity(items.len());
    for item in &items {
      fence_li.push(self.inner.store().shard_fence(&item.key)?);
    }
    let ts = self
      .inner
      .store()
      .write_batch(&fence_li, &items, None)
      .await?;
    let shifted = HlcTs::new(
      ts.physical_ms.saturating_add(self.clock_offset_ms.get()),
      ts.logical,
    );
    Ok(hlc_to_tso(shifted)?.get())
  }

  /// Reads one physical key from the backing store at `ts` (`u64::MAX` reads latest).
  pub async fn get_value(&self, physical_key: &[u8], ts: u64) -> TestResult<Option<Vec<u8>>> {
    let read_ts = if ts == u64::MAX {
      None
    } else {
      map_external_read_ts(tso_to_hlc(Tso::new(ts)))
    };
    Ok(self.inner.store().get(physical_key, read_ts, None).await?)
  }

  /// All physical ranges removed through `delete_range`.
  pub fn destroy_li(&self) -> Vec<DestroyInterval> {
    self.destroy_li.borrow().clone()
  }

  /// Total `scan` calls executed across scoped [`TestStore`] instances.
  pub fn scan_call_cnt(&self) -> u64 {
    self.scan_limit_li.borrow().len() as u64
  }

  /// Scan `limit` arguments recorded across scoped [`TestStore`] instances.
  pub fn scan_limit_li(&self) -> Vec<usize> {
    self.scan_limit_li.borrow().clone()
  }

  /// Total committed transactions or raw batches executed through [`TestStore`].
  pub fn commit_call_cnt(&self) -> u64 {
    self.commit_call_cnt.get()
  }

  /// Current transaction safe point of `keyspace_id`.
  pub fn txn_safe_point(&self, keyspace_id: u32) -> u64 {
    self
      .safe_points
      .gc_bound(keyspace_id)
      .map_or(0, |b| b.txn_safe_point)
  }

  /// Current GC compaction safe point of `keyspace_id`.
  pub fn gc_safe_point(&self, keyspace_id: u32) -> u64 {
    self
      .safe_points
      .gc_bound(keyspace_id)
      .map_or(0, |b| b.gc_safe_point)
  }

  /// Advances `txn_safe_point` on `keyspace_id`.
  pub fn advance_txn_safe_point_sync(&self, keyspace_id: u32, target: u64) -> TestResult<u64> {
    Ok(
      self
        .safe_points
        .advance_txn_safe_point(keyspace_id, target, Instant::now())?,
    )
  }

  /// Advances `gc_safe_point` on `keyspace_id`.
  pub fn advance_gc_safe_point_sync(&self, keyspace_id: u32, target: u64) -> TestResult<u64> {
    Ok(
      self
        .safe_points
        .advance_gc_safe_point(keyspace_id, target, Instant::now())?,
    )
  }
}

impl SafePointPlane for TestCluster {
  fn gc_bound(&self, keyspace_id: u32) -> anydb_ddl::Result<GcBound> {
    self.safe_points.gc_bound(keyspace_id)
  }

  fn advance_txn_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
    now: Instant,
  ) -> anydb_ddl::Result<u64> {
    self
      .safe_points
      .advance_txn_safe_point(keyspace_id, target, now)
  }

  fn advance_gc_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
    now: Instant,
  ) -> anydb_ddl::Result<u64> {
    self
      .safe_points
      .advance_gc_safe_point(keyspace_id, target, now)
  }

  fn set_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_s: i64,
    now: Instant,
  ) -> anydb_ddl::Result<u64> {
    self
      .safe_points
      .set_barrier(keyspace_id, barrier_id, barrier_ts, ttl_s, now)
  }

  fn delete_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    now: Instant,
  ) -> anydb_ddl::Result<Option<u64>> {
    self
      .safe_points
      .delete_barrier(keyspace_id, barrier_id, now)
  }
}

/// Maps an external shifted TSO timestamp back onto `MemKvStore`'s logical tick.
fn map_external_read_ts(ts: HlcTs) -> Option<HlcTs> {
  if ts.physical_ms < BASE_CLOCK_MS {
    None
  } else {
    Some(HlcTs::new(1, ts.logical))
  }
}

/// Scoped keyspace store with deterministic wall-clock offset and telemetry.
#[derive(Clone)]
pub struct TestStore {
  inner: ScopedMemKvStore,
  clock_offset_ms: Rc<Cell<u64>>,
  destroy_li: Rc<RefCell<Vec<DestroyInterval>>>,
  scan_limit_li: Rc<RefCell<Vec<usize>>>,
  commit_call_cnt: Rc<Cell<u64>>,
}

impl TestStore {
  /// Keyspace codec bound to this store.
  pub fn codec(&self) -> &KeyspaceCodec {
    self.inner.codec()
  }
}

/// Transaction wrapper shifting `start_ts` and `commit_ts` by `clock_offset_ms`.
pub struct TestTxn {
  inner: ScopedMemKvTxn,
  clock_offset_ms: u64,
  scan_limit_li: Rc<RefCell<Vec<usize>>>,
  commit_call_cnt: Rc<Cell<u64>>,
}

impl KvTxn for TestTxn {
  fn start_ts(&self) -> HlcTs {
    let base = self.inner.start_ts();
    HlcTs::new(
      base.physical_ms.saturating_add(self.clock_offset_ms),
      base.logical,
    )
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
    self.scan_limit_li.borrow_mut().push(range.limit);
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.scan_limit_li.borrow_mut().push(range.limit);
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
    fence_li: &[anydb_spi_kv::ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    let offset = self.clock_offset_ms;
    self.commit_call_cnt.set(self.commit_call_cnt.get().saturating_add(1));
    let mut res = self.inner.commit(fence_li, deadline).await?;
    res.commit_ts.physical_ms = res.commit_ts.physical_ms.saturating_add(offset);
    Ok(res)
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for TestStore {
  type Txn = TestTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<anydb_spi_kv::ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    let mapped = read_ts.and_then(map_external_read_ts);
    self.inner.get(key, mapped, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<anydb_spi_kv::VersionedVal>> {
    let mapped = read_ts.and_then(map_external_read_ts);
    self.inner.get_versioned(key, mapped, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    let mapped = read_ts.and_then(map_external_read_ts);
    self.inner.batch_get(key_li, mapped, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.scan_limit_li.borrow_mut().push(range.limit);
    let mapped = read_ts.and_then(map_external_read_ts);
    self.inner.scan(range, mapped, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.scan_limit_li.borrow_mut().push(range.limit);
    let mapped = read_ts.and_then(map_external_read_ts);
    self.inner.scan_into(range, mapped, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[anydb_spi_kv::ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.commit_call_cnt.set(self.commit_call_cnt.get().saturating_add(1));
    let mut ts = self.inner.write_batch(fence_li, item_li, deadline).await?;
    ts.physical_ms = ts.physical_ms.saturating_add(self.clock_offset_ms.get());
    Ok(ts)
  }

  async fn delete_range(
    &self,
    fence_li: &[anydb_spi_kv::ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    let removed = self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await?;
    let (phys_start, phys_end) = self.inner.codec().pack_range(start, end);
    self.destroy_li.borrow_mut().push((phys_start, phys_end));
    Ok(removed)
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    let offset = self.clock_offset_ms.get();
    let inner = self.inner.begin(deadline).await?;
    Ok(TestTxn {
      inner,
      clock_offset_ms: offset,
      scan_limit_li: Rc::clone(&self.scan_limit_li),
      commit_call_cnt: Rc::clone(&self.commit_call_cnt),
    })
  }
}

impl CdcSource for TestStore {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    let mapped_ts = map_external_read_ts(after.commit_ts).unwrap_or(HlcTs::ZERO);
    let mapped = CdcCursor::new(mapped_ts, after.seq);
    let offset = self.clock_offset_ms.get();
    let mut page = self.inner.poll_cdc(mapped, limit, deadline).await?;
    for ev in &mut page.event_li {
      ev.commit_ts.physical_ms = ev.commit_ts.physical_ms.saturating_add(offset);
    }
    if page.event_li.is_empty() && page.next_cursor == mapped {
      page.next_cursor = after;
    } else {
      page.next_cursor.commit_ts.physical_ms =
        page.next_cursor.commit_ts.physical_ms.saturating_add(offset);
    }
    Ok(page)
  }
}

/// Client wrapper that aborts the token on the Nth scan call.
#[derive(Clone)]
pub struct AbortAfterScan {
  inner: TestStore,
  source: Rc<AbortSource>,
  remaining: Rc<Cell<usize>>,
  scan_cap: usize,
}

impl AbortAfterScan {
  /// Wraps `inner` so the returned token aborts during scan number `after`.
  pub fn new(inner: TestStore, after: u32) -> (Self, AbortToken) {
    let source = Rc::new(AbortSource::new());
    let token = source.token();
    (
      Self {
        inner,
        source,
        remaining: Rc::new(Cell::new(after as usize)),
        scan_cap: 0,
      },
      token,
    )
  }

  /// Caps every forwarded scan page to `scan_cap` rows when nonzero.
  pub fn with_scan_cap(mut self, scan_cap: usize) -> Self {
    self.scan_cap = scan_cap;
    self
  }
}

impl KvStore for AbortAfterScan {
  type Txn = TestTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<anydb_spi_kv::ShardFence> {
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
  ) -> KvResult<Option<anydb_spi_kv::VersionedVal>> {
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
    let mut bounded = range.clone();
    if self.scan_cap > 0 {
      bounded.limit = bounded.limit.min(self.scan_cap);
    }
    let left = self.remaining.get();
    if left > 0 {
      self.remaining.set(left - 1);
      if left == 1 {
        self.source.abort();
      }
    }
    self.inner.scan(&bounded, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    let mut bounded = range.clone();
    if self.scan_cap > 0 {
      bounded.limit = bounded.limit.min(self.scan_cap);
    }
    let left = self.remaining.get();
    if left > 0 {
      self.remaining.set(left - 1);
      if left == 1 {
        self.source.abort();
      }
    }
    self.inner.scan_into(&bounded, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[anydb_spi_kv::ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[anydb_spi_kv::ShardFence],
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

/// Store wrapper that injects one `KvErr::Conflict` on the next transaction commit.
#[derive(Clone)]
pub struct ConflictOnceStore {
  inner: TestStore,
  armed: Rc<Cell<bool>>,
}

/// Transaction wrapper paired with [`ConflictOnceStore`].
pub struct ConflictOnceTxn {
  inner: TestTxn,
  armed: Rc<Cell<bool>>,
}

impl ConflictOnceStore {
  /// Wraps `inner` so its next `KvTxn::commit` fails once with `KvErr::Conflict`.
  pub fn new(inner: TestStore) -> Self {
    Self {
      inner,
      armed: Rc::new(Cell::new(true)),
    }
  }

  /// Wraps `inner` with conflict injection initially disabled.
  pub fn new_disarmed(inner: TestStore) -> Self {
    Self {
      inner,
      armed: Rc::new(Cell::new(false)),
    }
  }

  /// Arms one `KvErr::Conflict` injection for the next transaction commit.
  pub fn arm(&self) {
    self.armed.set(true);
  }
}

impl KvTxn for ConflictOnceTxn {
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
    fence_li: &[anydb_spi_kv::ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    if self.armed.replace(false) {
      let _ = self.inner.rollback().await;
      return Err(KvErr::Conflict);
    }
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for ConflictOnceStore {
  type Txn = ConflictOnceTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<anydb_spi_kv::ShardFence> {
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
  ) -> KvResult<Option<anydb_spi_kv::VersionedVal>> {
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
    fence_li: &[anydb_spi_kv::ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[anydb_spi_kv::ShardFence],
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
    Ok(ConflictOnceTxn {
      inner,
      armed: Rc::clone(&self.armed),
    })
  }
}
