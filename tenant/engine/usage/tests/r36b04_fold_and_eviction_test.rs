//! R03 integration tests covering batch folding, concurrency, retention watermark, and eviction.

use core::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::{error, rc::Rc, result::Result as StdResult};

use anydb_base::{
  DatabaseId, KeyRange, MetaUsageDelta, OrgId, RawUsageDelta, TimeoutBudget, UserId,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_rel_sys::{
  USAGE_PUB_SCHEMA, USAGE_ROLLUP_SCHEMA, UsageMetaDeltaRow, UsageMetaDeltaRowKey,
};
use anydb_spi_kv::{
  CommitRes, KeyRange as SpiKeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode,
  LockWaitPolicy, ScanStatus, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_rel::{RelKey, RelRow};
use anydb_spi_type::{DeadlineMs, EngineId, Epoch};
use anydb_usage::{
  Error, GRANULARITY_LIFETIME, HOUR_MS, KvUsageStore, LocalMetaUsageBatch, LocalUsageBatch, Result,
  SUBJECT_DB, UsageRow, UsageStore, UsageTarget, all_colocated_range, channel_pair,
  channel_with_id, current_hour_ms, decode_usage_delta_row, decode_usage_meta_delta_row,
  decode_usage_rollup_row, delta_to_usage_row, encode_usage_delta_row, meta_delta_from_row,
  parse_colocated_usage_key, raw_delta_from_row, usage_delta_key,
};
use hio_sync::{AbortSource, AbortToken};
use hlc_clock::HlcTs;

type TestResult = StdResult<(), Box<dyn error::Error>>;

fn block_on<F: Future>(mut fut: Pin<Box<F>>) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
  }
}

async fn join_two<A, B, FA: Future<Output = A>, FB: Future<Output = B>>(fa: FA, fb: FB) -> (A, B) {
  let mut fa = pin!(fa);
  let mut fb = pin!(fb);
  let mut out_a = None;
  let mut out_b = None;
  poll_fn(|cx| {
    if out_a.is_none()
      && let Poll::Ready(val) = fa.as_mut().poll(cx)
    {
      out_a = Some(val);
    }
    if out_b.is_none()
      && let Poll::Ready(val) = fb.as_mut().poll(cx)
    {
      out_b = Some(val);
    }
    if out_a.is_some() && out_b.is_some() {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  })
  .await;
  (out_a.expect("a ready"), out_b.expect("b ready"))
}

#[derive(Default)]
struct MemoryStore {
  rows: RefCell<Vec<UsageRow>>,
}

impl MemoryStore {
  fn new() -> Self {
    Self::default()
  }
}

impl UsageStore for MemoryStore {
  async fn writer_epoch(&self) -> Result<u64> {
    Ok(42)
  }
  async fn write_target(
    &self,
    target: UsageTarget,
    row_li: &[UsageRow],
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<()> {
    let mut rows = self.rows.borrow_mut();
    for row in row_li {
      assert_eq!(row.target, target);
      if let Some(slot) = rows.iter_mut().find(|existing| existing.key == row.key) {
        slot.value = row.value.clone();
      } else {
        rows.push(row.clone());
      }
    }
    Ok(())
  }

  async fn scan_range(
    &self,
    _target: UsageTarget,
    _range: &KeyRange,
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<Vec<UsageRow>> {
    Ok(Vec::new())
  }

  async fn delete_range(
    &self,
    _target: UsageTarget,
    _range: &KeyRange,
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<()> {
    Ok(())
  }
}

fn empty_budget() -> TimeoutBudget {
  TimeoutBudget::empty()
}

fn test_abort() -> (AbortSource, AbortToken) {
  let src = AbortSource::new();
  let token = src.token();
  (src, token)
}

fn raw_row(target: UsageTarget, hour: u64, org: u64, db: u64, storage: i64) -> UsageRow {
  let engine = EngineId::PG;
  let row = delta_to_usage_row(
    org,
    SUBJECT_DB,
    db,
    engine,
    hour,
    RawUsageDelta::new(0, 0, storage),
  );
  UsageRow {
    target,
    key: usage_delta_key(org, SUBJECT_DB, db, engine.get(), hour),
    value: encode_usage_delta_row(&row).expect("valid delta row"),
  }
}

#[derive(Clone)]
struct FaultKvStore {
  inner: ScopedMemKvStore,
  next_commit_err: Rc<RefCell<Option<KvErr>>>,
  scanned_rows: Rc<Cell<usize>>,
}

impl FaultKvStore {
  fn new(inner: ScopedMemKvStore) -> Self {
    Self {
      inner,
      next_commit_err: Rc::new(RefCell::new(None)),
      scanned_rows: Rc::new(Cell::new(0)),
    }
  }

  fn reset_scan_cnt(&self) {
    self.scanned_rows.set(0);
  }

  fn scanned_rows(&self) -> usize {
    self.scanned_rows.get()
  }

  fn inject_commit_error(&self, err: KvErr) {
    *self.next_commit_err.borrow_mut() = Some(err);
  }

  fn inject_commit_conflict(&self) {
    self.inject_commit_error(KvErr::Conflict);
  }
}

struct FaultKvTxn {
  inner: ScopedMemKvTxn,
  next_commit_err: Rc<RefCell<Option<KvErr>>>,
  scanned_rows: Rc<Cell<usize>>,
}

impl KvTxn for FaultKvTxn {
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

  async fn scan(&self, range: &SpiKeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    let pairs = self.inner.scan(range, deadline).await?;
    self
      .scanned_rows
      .set(self.scanned_rows.get().saturating_add(pairs.len()));
    Ok(pairs)
  }

  async fn scan_into(
    &self,
    range: &SpiKeyRange,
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
    let injected = self.next_commit_err.borrow_mut().take();
    if let Some(err) = injected {
      let _ = self.inner.rollback().await;
      return Err(err);
    }
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for FaultKvStore {
  type Txn = FaultKvTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<anydb_spi_kv::ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, ts, deadline).await
  }
  async fn get_versioned(
    &self,
    key: &[u8],
    ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<anydb_spi_kv::VersionedVal>> {
    self.inner.get_versioned(key, ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, ts, deadline).await
  }

  async fn scan(
    &self,
    range: &SpiKeyRange,
    ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    let pairs = self.inner.scan(range, ts, deadline).await?;
    self
      .scanned_rows
      .set(self.scanned_rows.get().saturating_add(pairs.len()));
    Ok(pairs)
  }

  async fn scan_into(
    &self,
    range: &SpiKeyRange,
    ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, ts, out, deadline).await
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
    Ok(FaultKvTxn {
      inner: self.inner.begin(deadline).await?,
      next_commit_err: self.next_commit_err.clone(),
      scanned_rows: Rc::clone(&self.scanned_rows),
    })
  }
}

async fn open_store() -> Result<(FaultKvStore, KvUsageStore<FaultKvStore>)> {
  let cluster = MockKvCluster::new();
  let sys = FaultKvStore::new(cluster.scoped_by_name("anydb")?);
  let engine = FaultKvStore::new(cluster.scoped_by_name("anydb_pg")?);
  Ok((
    engine.clone(),
    KvUsageStore::new(sys).with_engine(EngineId::PG, engine),
  ))
}

fn lifetime_rollup_bytes(rows: &[UsageRow]) -> Vec<i64> {
  let mut out = Vec::new();
  for row in rows {
    let (_, table_id, tag) =
      parse_colocated_usage_key(row.key.as_slice()).expect("usage key must be colocated");
    assert_eq!(tag, b'r');
    assert!(
      table_id == USAGE_ROLLUP_SCHEMA.table_id || table_id == USAGE_PUB_SCHEMA.table_id,
      "unexpected colocated table {table_id}"
    );
    if table_id == USAGE_ROLLUP_SCHEMA.table_id {
      let rollup = decode_usage_rollup_row(row.key.as_slice(), row.value.as_slice())
        .expect("valid rollup row");
      if rollup.granularity == GRANULARITY_LIFETIME {
        out.push(rollup.byte_cnt);
      }
    }
  }
  out
}

#[test]
fn fold_batches_many_orgs_and_keeps_each_summary() -> TestResult {
  block_on(Box::pin(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineId::PG);
    let (_source, abort) = test_abort();
    let hour = 10_u64;
    let rows: Vec<UsageRow> = (0..10_000_u64)
      .map(|org| raw_row(target, hour, org + 1, 1, 1))
      .collect();
    store
      .write_target(target, &rows, empty_budget(), &abort)
      .await?;
    assert_eq!(
      store
        .fold_sealed_hours([target], hour + 1, empty_budget(), &abort)
        .await?,
      10_000
    );
    let remaining = store
      .scan_range(target, &all_colocated_range(), empty_budget(), &abort)
      .await?;
    let bytes = lifetime_rollup_bytes(&remaining);
    assert_eq!(bytes.len(), 20_000);
    assert!(bytes.iter().all(|&byte| byte == 1));
    for org in [1_u64, 5_000, 10_000] {
      let summary = store
        .read_db_summary(
          target,
          OrgId::new(org),
          DatabaseId::new(1),
          empty_budget(),
          &abort,
        )
        .await?
        .ok_or("missing db summary")?;
      assert_eq!(summary.data_byte, 1);
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn concurrent_fold_does_not_double_count() -> TestResult {
  block_on(Box::pin(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineId::PG);
    let (_source, abort) = test_abort();
    let hour = 20_u64;
    store
      .write_target(
        target,
        &[raw_row(target, hour, 1, 1, 1_000)],
        empty_budget(),
        &abort,
      )
      .await?;
    let left = store.fold_sealed_hours([target], hour + 1, empty_budget(), &abort);
    let right = store.fold_sealed_hours([target], hour + 1, empty_budget(), &abort);
    let (left_res, right_res) = join_two(left, right).await;
    let removed = left_res? + right_res?;
    assert_eq!(removed, 1);
    let summary = store
      .read_db_summary(
        target,
        OrgId::new(1),
        DatabaseId::new(1),
        empty_budget(),
        &abort,
      )
      .await?
      .ok_or("missing db summary")?;
    assert_eq!(summary.data_byte, 1_000);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn failed_fold_blocks_retention_delete_for_unfolded_hours() -> TestResult {
  block_on(Box::pin(async {
    let (engine, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineId::PG);
    let (_source, abort) = test_abort();
    let hour = 30_u64;
    store
      .write_target(
        target,
        &[raw_row(target, hour, 1, 1, 7)],
        empty_budget(),
        &abort,
      )
      .await?;
    engine.inject_commit_error(KvErr::Unavailable(Box::from("injected fault")));
    assert!(matches!(
      store
        .fold_sealed_hours([target], hour + 1, empty_budget(), &abort)
        .await,
      Err(Error::Kv(KvErr::Unavailable(_)))
    ));
    store
      .delete_range(target, &all_colocated_range(), empty_budget(), &abort)
      .await?;
    let rows = store
      .scan_range(target, &all_colocated_range(), empty_budget(), &abort)
      .await?;
    assert_eq!(rows.len(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn retention_delete_is_clamped_to_folded_watermark() -> TestResult {
  block_on(Box::pin(async {
    let (_cluster, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineId::PG);
    let (_source, abort) = test_abort();
    let folded_hour = 10_u64;
    let live_hour = 20_u64;
    store
      .write_target(
        target,
        &[
          raw_row(target, folded_hour, 1, 1, 10),
          raw_row(target, live_hour, 2, 2, 20),
        ],
        empty_budget(),
        &abort,
      )
      .await?;
    assert_eq!(
      store
        .fold_sealed_hours([target], folded_hour + 5, empty_budget(), &abort)
        .await?,
      1
    );
    store
      .delete_range(target, &all_colocated_range(), empty_budget(), &abort)
      .await?;
    let rows = store
      .scan_range(target, &all_colocated_range(), empty_budget(), &abort)
      .await?;
    let live_deltas: Vec<_> = rows
      .iter()
      .filter_map(|row| decode_usage_delta_row(row.key.as_slice(), row.value.as_slice()).ok())
      .collect();
    assert_eq!(live_deltas.len(), 1);
    assert_eq!(raw_delta_from_row(&live_deltas[0]).storage_byte_delta, 20);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn collector_keeps_bucket_inside_settle_grace_and_merges_late_delta() -> TestResult {
  block_on(Box::pin(async {
    let (_cluster, store) = open_store().await?;
    let (sender, receiver) = channel_pair(8);
    let sink = sender.sink();
    let mut collector = receiver.into_collector(9).with_engine(EngineId::PG);
    let (_source, abort) = test_abort();
    let hour = current_hour_ms() / HOUR_MS;
    let mut first = LocalUsageBatch::default();
    first.insert(
      (OrgId::new(1), DatabaseId::new(1), UserId::new(1), hour),
      RawUsageDelta::new(0, 0, 1_000),
    );
    sink.try_send_batch(first).map_err(|_| "send failed")?;
    assert_eq!(collector.flush(&store, empty_budget(), &abort).await?, 2);
    let evicted = collector.evict_expired_buckets_at((hour + 1) * HOUR_MS + 5 * 60_000);
    assert_eq!(evicted, 0);
    let mut late = LocalUsageBatch::default();
    late.insert(
      (OrgId::new(1), DatabaseId::new(1), UserId::new(1), hour),
      RawUsageDelta::new(0, 0, 10),
    );
    sink.try_send_batch(late).map_err(|_| "send failed")?;
    assert_eq!(collector.flush(&store, empty_budget(), &abort).await?, 2);
    let target = UsageTarget::Engine(EngineId::PG);
    assert_eq!(
      store
        .fold_sealed_hours([target], hour + 1, empty_budget(), &abort)
        .await?,
      2
    );
    let summary = store
      .read_db_summary(
        target,
        OrgId::new(1),
        DatabaseId::new(1),
        empty_budget(),
        &abort,
      )
      .await?
      .ok_or("missing db summary")?;
    assert_eq!(summary.data_byte, 1_010);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn memory_cap_eviction_rotates_boot_epoch() -> TestResult {
  block_on(Box::pin(async {
    let (sink, collector) = channel_with_id(8, 9, 42);
    let mut collector = collector.with_batch_limits(8, 8);
    let store = MemoryStore::new();
    let (_source, abort) = test_abort();
    let hour = current_hour_ms() / HOUR_MS;
    let mut first = LocalMetaUsageBatch::default();
    for db in 1..=4_u64 {
      first.insert(
        (OrgId::new(1), DatabaseId::new(db), hour),
        MetaUsageDelta::new(if db == 1 { 1_000 } else { 1 }, 0, 0, 0),
      );
    }
    sink.try_send_meta_batch(first).map_err(|_| "send failed")?;
    assert_eq!(collector.flush(&store, empty_budget(), &abort).await?, 4);
    assert_eq!(collector.boot_epoch(), Some(42));
    let mut second = LocalMetaUsageBatch::default();
    for db in 10..=14_u64 {
      second.insert(
        (OrgId::new(1), DatabaseId::new(db), hour),
        MetaUsageDelta::new(5, 0, 0, 0),
      );
    }
    sink
      .try_send_meta_batch(second)
      .map_err(|_| "send failed")?;
    assert_eq!(collector.flush(&store, empty_budget(), &abort).await?, 5);
    let rotated = collector.boot_epoch().ok_or("missing rotated epoch")?;
    assert_ne!(rotated, 42);
    let mut late = LocalMetaUsageBatch::default();
    late.insert(
      (OrgId::new(1), DatabaseId::new(1), hour),
      MetaUsageDelta::new(7, 0, 0, 0),
    );
    sink.try_send_meta_batch(late).map_err(|_| "send failed")?;
    assert_eq!(collector.flush(&store, empty_budget(), &abort).await?, 1);
    assert_eq!(collector.boot_epoch(), Some(rotated));
    let rows = store.rows.borrow();
    let late_row = rows.last().ok_or("missing late row")?;
    let (_, table_id, tag) =
      parse_colocated_usage_key(late_row.key.as_slice()).ok_or("colocated key")?;
    assert_eq!(table_id, UsageMetaDeltaRow::TABLE);
    assert_eq!(tag, b'r');
    let late_key =
      UsageMetaDeltaRowKey::decode(&late_row.key.as_slice()[19..]).map_err(|_| "meta key")?;
    assert_eq!(late_key.resource_id, 1);
    assert_eq!(late_key.boot_epoch, rotated);
    assert_eq!(
      meta_delta_from_row(&decode_usage_meta_delta_row(
        late_row.key.as_slice(),
        late_row.value.as_slice(),
      )?),
      MetaUsageDelta::new(7, 0, 0, 0)
    );
    let old_row = rows
      .iter()
      .find(|row| {
        parse_colocated_usage_key(row.key.as_slice())
          .and_then(|(_, tid, tag)| {
            (tid == UsageMetaDeltaRow::TABLE && tag == b'r')
              .then(|| UsageMetaDeltaRowKey::decode(&row.key.as_slice()[19..]).ok())
          })
          .flatten()
          .is_some_and(|pk| pk.resource_id == 1 && pk.boot_epoch == 42)
      })
      .ok_or("missing old row")?;
    assert_eq!(
      meta_delta_from_row(&decode_usage_meta_delta_row(
        old_row.key.as_slice(),
        old_row.value.as_slice(),
      )?),
      MetaUsageDelta::new(1_000, 0, 0, 0)
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn retention_delete_retries_prewrite_conflict() -> TestResult {
  block_on(Box::pin(async {
    let (engine, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineId::PG);
    let (_source, abort) = test_abort();
    let hour = 30_u64;
    store
      .write_target(
        target,
        &[
          raw_row(target, hour, 1, 1, 10),
          raw_row(target, hour, 2, 2, 20),
        ],
        empty_budget(),
        &abort,
      )
      .await?;
    assert_eq!(
      store
        .fold_sealed_hours([target], hour + 5, empty_budget(), &abort)
        .await?,
      2
    );
    engine.inject_commit_conflict();
    store
      .delete_range(target, &all_colocated_range(), empty_budget(), &abort)
      .await?;
    let rows = store
      .scan_range(target, &all_colocated_range(), empty_budget(), &abort)
      .await?;
    let mut bytes = lifetime_rollup_bytes(&rows);
    bytes.sort_unstable();
    assert_eq!(bytes, vec![10, 10, 20, 20]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn rv6_04_single_pass_fold_24_hours_1000_rows_scans_at_most_2n() -> TestResult {
  block_on(Box::pin(async {
    let (engine, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineId::PG);
    let (_source, abort) = test_abort();

    // Seed 1,000 delta rows across 24 unsealed hours (hours 1..=24) across 42 orgs.
    let mut rows = Vec::with_capacity(1_000);
    for idx in 0_u64..1_000 {
      let hour = (idx % 24) + 1;
      let org = (idx / 24) + 1;
      let db = (idx % 3) + 1;
      rows.push(raw_row(target, hour, org, db, 10));
    }
    store
      .write_target(target, &rows, empty_budget(), &abort)
      .await?;

    engine.reset_scan_cnt();
    let removed = store
      .fold_sealed_hours([target], 25, empty_budget(), &abort)
      .await?;
    assert_eq!(removed, 1_000);
    assert!(
      engine.scanned_rows() <= 2 * 1_000,
      "single-pass streaming fold must scan <= 2*N rows (got {})",
      engine.scanned_rows()
    );

    // Check independent deterministic ground truth for org 1 db 1:
    // indices i in 0..24 belong to org 1, db = (i%3)+1 == 1 at i = 0,3,6,...,21 (8 rows * 10 = 80).
    let summary = store
      .read_db_summary(
        target,
        OrgId::new(1),
        DatabaseId::new(1),
        empty_budget(),
        &abort,
      )
      .await?
      .ok_or("missing org 1 db 1 summary")?;
    assert_eq!(summary.data_byte, 80);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn rv6_04_corrupt_usage_delta_row_fails_closed_without_silent_skip() -> TestResult {
  block_on(Box::pin(async {
    let (engine, store) = open_store().await?;
    let target = UsageTarget::Engine(EngineId::PG);
    let (_source, abort) = test_abort();

    // Inject corrupt raw SROW bytes directly into KV under a valid usage_delta key.
    let bad_key = usage_delta_key(1, SUBJECT_DB, 1, EngineId::PG.get(), 5);
    let fence = engine.shard_fence(bad_key.as_slice())?;
    engine
      .write_batch(
        &[fence],
        &[WriteItem {
          key: bad_key.into_vec(),
          op: WriteOp::Put(b"corrupt_srow_bytes".to_vec()),
          cond: WriteCond::None,
        }],
        None,
      )
      .await?;
    let err = store
      .fold_sealed_hours([target], 10, empty_budget(), &abort)
      .await;
    assert!(
      matches!(err, Err(Error::CorruptValue)),
      "corrupt usage_delta row must fail closed with Error::CorruptValue, got {err:?}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
