//! Deterministic meters covering hour boundaries, backpressure and crash loss.

use core::{
  cell::Cell,
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{error::Error, hint::black_box, rc::Rc, time::Instant};

use anydb_base::{DatabaseId, OrgId, RawUsageDelta, TimeoutBudget, UserId};
use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy, ScanStatus,
  ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, EngineId, Epoch, HlcTs};
use anydb_usage::{
  HOUR_MS, KvUsageStore, LocalUsageBatch, LocalUsageKey, UsageSink, UsageStore, UsageTarget,
  all_colocated_range, channel_pair, current_hour_ms, decode_usage_delta_row,
};
use anydb_usage_worker::{FlushError, UsageBuffer};
use anydb_valkey_engine::{Access, METERING_ENABLED, Meter, Session};
use anydb_valkey_lua::ScriptStore;
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::{AbortSource, AbortToken};

type TestResult = Result<(), Box<dyn Error>>;

fn session() -> Session {
  Session {
    org: OrgId::new(1),
    resource: DatabaseId::new(101),
    user: UserId::new(7),
    generation: 3,
    db: 0,
    access: Access {
      prefix: b"p:".to_vec(),
      read: true,
      write: true,
      script: true,
      replica: false,
    },
    scripts: ScriptStore::new(),
    version: Default::default(),
  }
}

fn key(hour: u64) -> LocalUsageKey {
  (OrgId::new(1), DatabaseId::new(101), UserId::new(7), hour)
}

fn delta(read_byte: u64, write_byte: u64) -> RawUsageDelta {
  RawUsageDelta::default().with_io_byte(read_byte, write_byte)
}

fn empty_budget() -> TimeoutBudget {
  TimeoutBudget::empty()
}

fn test_abort() -> (AbortSource, AbortToken) {
  let source = AbortSource::new();
  let token = source.token();
  (source, token)
}

fn send(sink: &UsageSink, key: LocalUsageKey, delta: RawUsageDelta) {
  let mut batch = LocalUsageBatch::default();
  batch.insert(key, delta);
  assert!(sink.try_send_batch(batch).is_ok());
}

#[test]
fn pipeline_crossing_hour_boundary_splits_buckets() -> TestResult {
  if !METERING_ENABLED {
    return TestResult::Ok(());
  }
  MockRuntime::new()?.block_on(async {
    let kv = MemKvStore::new();
    let (tx, rx) = channel_pair(8);
    let clock = Rc::new(Cell::new(100 * HOUR_MS + 500));
    let meter = Meter::with_clock(tx.sink(), Rc::clone(&clock));
    let mut collector = rx.into_collector_with_id(1, 2, EngineId::VALKEY);
    let mut session = session();
    let abort = AbortSource::new();
    let mut out = LocalBufMut::new();

    let first = b"SET p:a 1\r\nGET p:a\r\n";
    assert_eq!(
      session
        .pipeline(&kv, &meter, first, &mut out, &abort.token())
        .await?,
      first.len()
    );
    let first_out = out.len();
    out.clear();

    clock.set(101 * HOUR_MS + 500);
    let second = b"SET p:b 2\r\nGET p:b\r\n";
    assert_eq!(
      session
        .pipeline(&kv, &meter, second, &mut out, &abort.token())
        .await?,
      second.len()
    );
    let second_out = out.len();
    out.clear();

    meter.flush();
    collector.drain();
    let rows = collector
      .batch()
      .try_snapshot_dirty_li()
      .expect("snapshot_dirty_li");
    assert_eq!(rows.len(), 2);
    let first_row = rows.iter().find(|(k, _)| k.3 == 100).ok_or("hour 100")?;
    assert_eq!(
      (first_row.1.read_byte, first_row.1.write_byte),
      (first.len() as u64, first_out as u64)
    );
    let second_row = rows.iter().find(|(k, _)| k.3 == 101).ok_or("hour 101")?;
    assert_eq!(
      (second_row.1.read_byte, second_row.1.write_byte),
      (second.len() as u64, second_out as u64)
    );
    TestResult::Ok(())
  })
}

#[test]
fn partial_frame_bytes_are_never_counted_twice() -> TestResult {
  if !METERING_ENABLED {
    return TestResult::Ok(());
  }
  MockRuntime::new()?.block_on(async {
    let kv = MemKvStore::new();
    let (tx, rx) = channel_pair(8);
    let clock = Rc::new(Cell::new(200 * HOUR_MS + 1));
    let meter = Meter::with_clock(tx.sink(), Rc::clone(&clock));
    let mut collector = rx.into_collector_with_id(1, 2, EngineId::VALKEY);
    let mut session = session();
    let abort = AbortSource::new();
    let mut out = LocalBufMut::new();

    let first = b"SET p:x 0\r\nGET p:";
    let consumed = session
      .pipeline(&kv, &meter, first, &mut out, &abort.token())
      .await?;
    assert_eq!(consumed, b"SET p:x 0\r\n".len());
    assert_eq!(out.as_slice(), b"+OK\r\n");
    let first_out = out.len();
    meter.flush();
    collector.drain();
    let rows = collector
      .batch()
      .try_snapshot_dirty_li()
      .expect("snapshot_dirty_li");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1.read_byte, consumed as u64);

    let mut second = first[consumed..].to_vec();
    second.extend_from_slice(b"x\r\n");
    out.clear();
    let rest = session
      .pipeline(&kv, &meter, &second, &mut out, &abort.token())
      .await?;
    assert_eq!(rest, second.len());
    assert_eq!(out.as_slice(), b"$1\r\n0\r\n");
    let second_out = out.len();
    meter.flush();
    collector.drain();
    let rows = collector
      .batch()
      .try_snapshot_dirty_li()
      .expect("snapshot_dirty_li");
    assert_eq!(rows.len(), 1);
    let total = &rows[0].1;
    assert_eq!(total.read_byte, (consumed + rest) as u64);
    assert_eq!(
      total.read_byte,
      (b"SET p:x 0\r\n".len() + b"GET p:x\r\n".len()) as u64
    );
    assert_eq!(total.write_byte, (first_out + second_out) as u64);
    TestResult::Ok(())
  })
}

#[test]
fn error_replies_charge_their_exact_encoded_length() -> TestResult {
  if !METERING_ENABLED {
    return TestResult::Ok(());
  }
  MockRuntime::new()?.block_on(async {
    let kv = MemKvStore::new();
    let (tx, rx) = channel_pair(8);
    let clock = Rc::new(Cell::new(300 * HOUR_MS + 1));
    let meter = Meter::with_clock(tx.sink(), Rc::clone(&clock));
    let mut collector = rx.into_collector_with_id(1, 2, EngineId::VALKEY);
    let mut session = session();
    let abort = AbortSource::new();
    let mut out = LocalBufMut::new();
    let raw = b"NOPE\r\nSET p:x\r\n";
    assert_eq!(
      session
        .pipeline(&kv, &meter, raw, &mut out, &abort.token())
        .await?,
      raw.len()
    );
    let expected = b"-ERR unsupported command\r\n-ERR syntax error\r\n";
    assert_eq!(out.as_slice(), expected);
    meter.flush();
    collector.drain();
    let rows = collector
      .batch()
      .try_snapshot_dirty_li()
      .expect("snapshot_dirty_li");
    assert_eq!(rows.len(), 1);
    let delta = &rows[0].1;
    assert_eq!(delta.read_byte, raw.len() as u64);
    assert_eq!(delta.write_byte, expected.len() as u64);
    TestResult::Ok(())
  })
}

struct Gate(Rc<Cell<bool>>);

impl Future for Gate {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
    if self.0.get() {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  }
}

struct GatedStore {
  inner: MemKvStore,
  gate: Rc<Cell<bool>>,
}

impl GatedStore {
  fn new(gate: Rc<Cell<bool>>) -> Self {
    Self {
      inner: MemKvStore::new(),
      gate,
    }
  }
}

struct GatedTxn {
  inner: MemKvTxn,
  gate: Rc<Cell<bool>>,
}

impl KvStore for GatedStore {
  type Txn = GatedTxn;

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
    Ok(GatedTxn {
      inner: self.inner.begin(deadline).await?,
      gate: Rc::clone(&self.gate),
    })
  }
}

impl KvTxn for GatedTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    Gate(Rc::clone(&self.gate)).await;
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, value)
  }

  fn put_cond(&mut self, key: Vec<u8>, value: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, value, cond)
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

#[test]
fn suspended_lua_wait_is_excluded_from_lua_cpu_ns() -> TestResult {
  if !METERING_ENABLED {
    return TestResult::Ok(());
  }
  let gate = Rc::new(Cell::new(false));
  let kv = GatedStore::new(Rc::clone(&gate));
  let (tx, rx) = channel_pair(8);
  let meter = Meter::new(tx.sink());
  let mut collector = rx.into_collector_with_id(1, 2, EngineId::VALKEY);
  let mut session = session();
  let abort = AbortSource::new();
  let abort = abort.token();
  let mut out = LocalBufMut::new();
  let raw = b"EVAL \"return redis.call('GET', KEYS[1])\" 1 p:x\r\n";
  let used = {
    let mut fut = pin!(session.pipeline(&kv, &meter, raw, &mut out, &abort));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    let start = Instant::now();
    let deadline = start + Duration::from_millis(120);
    let mut acc = 0_u64;
    while Instant::now() < deadline {
      acc = acc.wrapping_add(black_box(start.elapsed().as_nanos() as u64));
    }
    black_box(acc);
    gate.set(true);
    let mut used = None;
    for _ in 0..16 {
      if let Poll::Ready(result) = fut.as_mut().poll(&mut cx) {
        used = Some(result);
        break;
      }
    }
    used.ok_or("pipeline did not resume after gate")??
  };
  assert_eq!(used, raw.len());
  meter.flush();
  collector.drain();
  let rows = collector
    .batch()
    .try_snapshot_dirty_li()
    .expect("snapshot_dirty_li");
  assert_eq!(rows.len(), 1);
  let lua_ns = rows[0].1.lua_cpu_ns;
  assert!(lua_ns > 0);
  assert!(
    lua_ns < 60_000_000,
    "suspended wait was charged to lua_cpu_ns: {lua_ns}"
  );
  TestResult::Ok(())
}

#[test]
fn full_queue_retains_batch_reports_drops_and_recovers() -> TestResult {
  let (sender, receiver) = channel_pair(1);
  let sink = sender.sink();
  let mut collector = receiver.into_collector_with_id(1, 2, EngineId::VALKEY);
  let sentinel = key(999);
  send(&sink, sentinel, delta(5, 0));

  let buffer = UsageBuffer::with_limits(8, 2);
  assert!(buffer.record(key(0), delta(11, 7)).0);
  assert!(buffer.record(key(1), delta(22, 8)).0);
  assert!(!buffer.record(key(2), delta(33, 9)).0);
  assert_eq!(buffer.pending_cnt(), 2);
  assert_eq!(buffer.dropped_cnt(), 1);

  buffer.flush(Some(&sink));
  assert_eq!(buffer.pending_cnt(), 2);
  assert_eq!(buffer.dropped_cnt(), 1);

  assert_eq!(collector.drain(), 1);
  buffer.flush(Some(&sink));
  assert_eq!(buffer.pending_cnt(), 0);
  assert_eq!(buffer.dropped_cnt(), 1);
  collector.drain();
  assert_eq!(collector.batch().get(sentinel), Some(delta(5, 0)));
  assert_eq!(collector.batch().get(key(0)), Some(delta(11, 7)));
  assert_eq!(collector.batch().get(key(1)), Some(delta(22, 8)));
  assert_eq!(collector.batch().get(key(2)), None);
  TestResult::Ok(())
}

#[test]
fn graceful_shutdown_drains_while_abnormal_drop_loses_memory() -> TestResult {
  let (sender, receiver) = channel_pair(4);
  let sink = sender.sink();
  let buffer = UsageBuffer::with_limits(8, 4);
  assert!(buffer.record(key(0), delta(11, 7)).0);
  assert!(buffer.record(key(1), delta(22, 8)).0);
  let recoverable = buffer.pending_cnt();
  assert_eq!((recoverable, buffer.dropped_cnt()), (2, 0));
  MockRuntime::new()?.block_on(buffer.shutdown(Some(sink)))?;
  assert_eq!(buffer.pending_cnt(), 0);
  assert_eq!(buffer.dropped_cnt(), 0);
  let mut collector = receiver.into_collector_with_id(1, 2, EngineId::VALKEY);
  assert_eq!(collector.drain(), 2);
  assert_eq!(collector.batch().get(key(0)), Some(delta(11, 7)));
  assert_eq!(collector.batch().get(key(1)), Some(delta(22, 8)));

  // An unavailable collector keeps the batch recoverable on a failed shutdown
  // while accounting hard-cap drops separately.
  let (closed_sender, closed_receiver) = channel_pair(4);
  let closed_sink = closed_sender.sink();
  drop(closed_receiver);
  let closed = UsageBuffer::with_limits(8, 2);
  assert!(closed.record(key(0), delta(11, 7)).0);
  assert!(closed.record(key(1), delta(22, 8)).0);
  assert!(!closed.record(key(2), delta(33, 9)).0);
  let closed_recoverable = closed.pending_cnt();
  let closed_dropped = closed.dropped_cnt();
  assert_eq!((closed_recoverable, closed_dropped), (2, 1));
  let start = Instant::now();
  assert!(matches!(
    MockRuntime::new()?.block_on(closed.shutdown(Some(closed_sink))),
    Err(FlushError::Unavailable)
  ));
  assert!(start.elapsed() < Duration::from_secs(1));
  assert_eq!(closed.pending_cnt(), closed_recoverable);
  assert_eq!(closed.dropped_cnt(), closed_dropped);

  let (sender, receiver) = channel_pair(4);
  let _sink = sender.sink();
  let crashed = UsageBuffer::with_limits(8, 4);
  assert!(crashed.record(key(0), delta(11, 7)).0);
  // Buckets still pending at an abnormal drop are possibly lost, not dropped
  // at the hard cap and never delivered to a collector.
  let possibly_lost = crashed.pending_cnt();
  assert_eq!((possibly_lost, crashed.dropped_cnt()), (1, 0));
  drop(crashed);
  let mut collector = receiver.into_collector_with_id(1, 2, EngineId::VALKEY);
  assert_eq!(collector.drain(), 0);
  assert_eq!(collector.batch().get(key(0)), None);
  TestResult::Ok(())
}

fn shared_usage_store() -> KvUsageStore<MemKvStore> {
  KvUsageStore::new(MemKvStore::new())
    .with_engine(EngineId::PG, MemKvStore::new())
    .with_shared_engine(EngineId::VALKEY, EngineId::PG)
}

fn delta_scope_li(row_li: &[anydb_usage::UsageRow]) -> Vec<(u16, u64)> {
  row_li
    .iter()
    .filter_map(|row| {
      decode_usage_delta_row(row.key.as_slice(), row.value.as_slice())
        .ok()
        .map(|decoded| (decoded.engine_id, decoded.hour_ts))
    })
    .collect()
}

#[test]
fn cross_engine_cleanup_preserves_unsettled_buckets() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = shared_usage_store();
    let (_source, abort) = test_abort();
    let base = current_hour_ms() / HOUR_MS;
    let settled = base;
    let unsettled = base + 1;

    let (vk_sender, vk_receiver) = channel_pair(8);
    let vk_sink = vk_sender.sink();
    let mut vk = vk_receiver.into_collector_with_id(1, 7, EngineId::VALKEY);
    let (pg_sender, pg_receiver) = channel_pair(8);
    let pg_sink = pg_sender.sink();
    let mut pg = pg_receiver.into_collector_with_id(1, 7, EngineId::PG);

    for hour in [settled, unsettled] {
      send(&vk_sink, key(hour), delta(10, 0));
      send(&pg_sink, key(hour), delta(20, 0));
    }
    assert_eq!(vk.flush(&store, empty_budget(), &abort).await?, 4);
    assert_eq!(pg.flush(&store, empty_budget(), &abort).await?, 4);

    let pg_target = UsageTarget::Engine(EngineId::PG);
    let vk_target = UsageTarget::Engine(EngineId::VALKEY);
    let range = all_colocated_range();
    assert_eq!(
      store
        .fold_sealed_hours([pg_target], settled + 1, empty_budget(), &abort)
        .await?,
      2
    );
    store
      .delete_range(pg_target, &range, empty_budget(), &abort)
      .await?;

    let vk_rows = store
      .scan_range(vk_target, &range, empty_budget(), &abort)
      .await?;
    let vk_deltas = delta_scope_li(&vk_rows);
    assert_eq!(vk_deltas.len(), 4);
    assert!(
      vk_deltas
        .iter()
        .all(|&(engine_id, _)| engine_id == EngineId::VALKEY.get())
    );
    let mut vk_hours: Vec<u64> = vk_deltas.iter().map(|&(_, hour_ts)| hour_ts).collect();
    vk_hours.sort_unstable();
    vk_hours.dedup();
    assert_eq!(vk_hours, vec![settled, unsettled]);

    let pg_rows = store
      .scan_range(pg_target, &range, empty_budget(), &abort)
      .await?;
    let pg_deltas = delta_scope_li(&pg_rows);
    assert_eq!(pg_deltas.len(), 2);
    assert!(
      pg_deltas
        .iter()
        .all(|&(engine_id, hour_ts)| engine_id == EngineId::PG.get() && hour_ts == unsettled)
    );
    TestResult::Ok(())
  })
}
