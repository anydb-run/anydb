use std::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  pin::pin,
  rc::Rc,
  task::{Context, Poll, Waker},
  time::{Duration, Instant},
};

use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_worker::NoopWorkerHost;
use anydb_rel_sys::{
  OutboxEntry, OutboxEnvelope, TRIGGER_ERROR_SCHEMA, TriggerErrorRecord, TriggerErrorRecordKey,
  schema_to_table_meta,
};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_rel::{RelKey, RelRow, RelStaticTable, RelTxn, RowBuilder, decode_static_row_with};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, DeadlineMs, EngineId, RowScratch, SchemaId, TableId, TenantId};
use anydb_spi_worker::{
  BundleLoader, EngineStats, ErrorRecord, ErrorSink, FnPath, ScheduledEvent, TriggerEvent,
  TriggerOutcome, WorkerBundle, WorkerChunk, WorkerChunkKind, WorkerEngine, WorkerErr, WorkerHost,
  WorkerQuota, WorkerReq, WorkerRes, WorkerResult,
};
use anydb_store::{KvRelEngine, rel_table_range};
use anydb_worker_trigger::{
  EngineInvoker, KvTriggerOutbox, OutboxItem, TriggerClock, TriggerDispatcher, TriggerErr,
  TriggerLoop, TriggerOutbox, TriggerWake, WorkerInvoker,
};
use hlc_clock::HlcTs;

use super::common::*;

#[derive(Clone)]
struct CountingScanStore {
  inner: MemKvStore,
  scan_cnt: Rc<Cell<usize>>,
}

struct CountingScanTxn<T> {
  inner: T,
  scan_cnt: Rc<Cell<usize>>,
}

impl<T: KvTxn> KvTxn for CountingScanTxn<T> {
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
    self.scan_cnt.set(self.scan_cnt.get() + 1);
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.scan_cnt.set(self.scan_cnt.get() + 1);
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
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for CountingScanStore {
  type Txn = CountingScanTxn<<MemKvStore as KvStore>::Txn>;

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
    self.scan_cnt.set(self.scan_cnt.get() + 1);
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.scan_cnt.set(self.scan_cnt.get() + 1);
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
    Ok(CountingScanTxn {
      inner: self.inner.begin(deadline).await?,
      scan_cnt: Rc::clone(&self.scan_cnt),
    })
  }
}

#[hio::test]
async fn rv38_05_cross_store_isolation_rollback_burst_and_delayed_commit() {
  // 1. Cross-store isolation on the same thread: Store A writes 10 new tenants -> Store B does 0 extra scans.
  let store_a = MemKvStore::new();
  let scan_b = Rc::new(Cell::new(0));
  let store_b = CountingScanStore {
    inner: MemKvStore::new(),
    scan_cnt: Rc::clone(&scan_b),
  };
  let outbox_a = KvTriggerOutbox::new(store_a.clone());
  let outbox_b = KvTriggerOutbox::new(store_b.clone());
  assert!(outbox_b.poll_ready(2_000, 16).await.unwrap().is_empty());
  scan_b.set(0);

  let mut txn_a = store_a.begin(None).await.unwrap();
  for offset in 0..10_u64 {
    let tid = TenantId::new(8_001 + offset).unwrap();
    let mut item = sample_item(70_001 + offset, "/ops/cert/iso", 2, 10);
    item.event.origin_tenant_id = tid;
    item.event.runner_tenant_id = tid;
    item.tenant_id = tid;
    outbox_a.enqueue_in_txn(&mut txn_a, &item).unwrap();
  }
  txn_a
    .commit(&[store_a.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();

  assert!(outbox_b.poll_ready(2_000, 16).await.unwrap().is_empty());
  assert_eq!(outbox_b.next_due_ms().await.unwrap(), None);
  assert_eq!(
    scan_b.get(),
    0,
    "Store A writes must trigger 0 KV probes on independent Store B"
  );

  // 2. Rollback never pollutes active_tenants: subsequent poll_ready/next_due_ms do 0 KV scans.
  let scan_rb = Rc::new(Cell::new(0));
  let kv_rb = CountingScanStore {
    inner: MemKvStore::new(),
    scan_cnt: Rc::clone(&scan_rb),
  };
  let outbox_rb = KvTriggerOutbox::new(kv_rb.clone());
  assert!(outbox_rb.poll_ready(2_000, 16).await.unwrap().is_empty());
  let mut tx_abort = kv_rb.begin(None).await.unwrap();
  let t_abort = TenantId::new(8_500).unwrap();
  let mut abort_item = sample_item(70_500, "/ops/cert/rb", 2, 10);
  abort_item.event.origin_tenant_id = t_abort;
  abort_item.event.runner_tenant_id = t_abort;
  abort_item.tenant_id = t_abort;
  outbox_rb
    .enqueue_in_txn(&mut tx_abort, &abort_item)
    .unwrap();
  assert!(
    !outbox_rb.is_tenant_cached(t_abort),
    "uncommitted enqueue_in_txn must not populate authoritative active_tenants"
  );
  tx_abort.rollback().await.unwrap();
  let _ = outbox_rb.poll_ready(2_000, 16).await.unwrap();
  assert!(!outbox_rb.is_tenant_cached(t_abort));
  scan_rb.set(0);
  assert!(outbox_rb.poll_ready(2_000, 16).await.unwrap().is_empty());
  assert_eq!(outbox_rb.next_due_ms().await.unwrap(), None);
  assert_eq!(
    scan_rb.get(),
    0,
    "rolled-back tenant must not stay cached and force scans on later polls"
  );

  // 3. Burst 300 new tenants (> 256) are all discovered without silent truncation.
  let kv_burst = MemKvStore::new();
  let reader_burst = KvTriggerOutbox::new(kv_burst.clone());
  assert!(reader_burst.poll_ready(2_000, 16).await.unwrap().is_empty());
  let writer_burst = KvTriggerOutbox::new(kv_burst.clone()).with_hub(reader_burst.hub());
  let mut txn_burst = kv_burst.begin(None).await.unwrap();
  let mut burst_tids = Vec::with_capacity(300);
  for idx in 0..300_u64 {
    let tid = TenantId::new(9_001 + idx).unwrap();
    burst_tids.push(tid);
    let mut item = sample_item(71_001 + idx, "/ops/cert/burst", 2, 10);
    item.event.origin_tenant_id = tid;
    item.event.runner_tenant_id = tid;
    item.tenant_id = tid;
    writer_burst.enqueue_in_txn(&mut txn_burst, &item).unwrap();
  }
  txn_burst
    .commit(&[kv_burst.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();
  writer_burst.notify_tenants_committed(&burst_tids);
  let ready_burst = reader_burst.poll_ready(2_000, 500).await.unwrap();
  assert_eq!(
    ready_burst.len(),
    300,
    "all 300 burst tenants must be discovered without dropping beyond 256"
  );

  // 4. Delayed commit contract:
  //    - Uncommitted enqueue_in_txn has zero hub side effects (0 speculative KV probes across 20 polls).
  //    - Without notify_tenant_committed, committed writes wait for commit notification or refresh/epoch.
  //    - Calling notify_tenant_committed or refresh_tenants after commit discovers the tenant 100%.
  let scan_delay = Rc::new(Cell::new(0));
  let kv_delay = CountingScanStore {
    inner: MemKvStore::new(),
    scan_cnt: Rc::clone(&scan_delay),
  };
  let reader_delay = KvTriggerOutbox::new(kv_delay.clone());
  assert!(reader_delay.poll_ready(2_000, 16).await.unwrap().is_empty());
  let base_delay_disc = reader_delay.full_discovery_cnt();
  let writer_delay = KvTriggerOutbox::new(kv_delay.clone()).with_hub(reader_delay.hub());
  let t_delay = TenantId::new(9_999).unwrap();
  let mut txn_delay = kv_delay.begin(None).await.unwrap();
  let mut delay_item = sample_item(79_999, "/ops/cert/delay", 2, 10);
  delay_item.event.origin_tenant_id = t_delay;
  delay_item.event.runner_tenant_id = t_delay;
  delay_item.tenant_id = t_delay;
  writer_delay
    .enqueue_in_txn(&mut txn_delay, &delay_item)
    .unwrap();
  assert!(!reader_delay.is_tenant_cached(t_delay));
  scan_delay.set(0);
  for _ in 0..20 {
    assert!(reader_delay.poll_ready(2_000, 16).await.unwrap().is_empty());
  }
  assert_eq!(
    scan_delay.get(),
    0,
    "uncommitted enqueue_in_txn must trigger 0 speculative KV scans"
  );
  txn_delay
    .commit(&[kv_delay.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();
  // Before notify_tenant_committed or refresh_tenants, reader does not speculatively probe KV.
  assert!(reader_delay.poll_ready(2_000, 16).await.unwrap().is_empty());
  assert_eq!(scan_delay.get(), 0);

  // Explicit commit notification immediately activates discovery without full rescan.
  writer_delay.notify_tenant_committed(t_delay);
  let ready_delay = reader_delay.poll_ready(2_000, 16).await.unwrap();
  assert_eq!(ready_delay.len(), 1);
  assert_eq!(ready_delay[0].event.event_id, 79_999);
  assert_eq!(reader_delay.full_discovery_cnt(), base_delay_disc);

  // Without notify_tenant_committed on a second delayed-commit tenant, refresh_tenants recovers it.
  let t_delay_refresh = TenantId::new(10_000).unwrap();
  let mut txn_delay2 = kv_delay.begin(None).await.unwrap();
  let mut delay_item2 = sample_item(80_000, "/ops/cert/delay2", 2, 10);
  delay_item2.event.origin_tenant_id = t_delay_refresh;
  delay_item2.event.runner_tenant_id = t_delay_refresh;
  delay_item2.tenant_id = t_delay_refresh;
  writer_delay
    .enqueue_in_txn(&mut txn_delay2, &delay_item2)
    .unwrap();
  for _ in 0..20 {
    let items = reader_delay.poll_ready(2_000, 16).await.unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].event.event_id, 79_999);
  }
  txn_delay2
    .commit(&[kv_delay.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();
  reader_delay.refresh_tenants();
  let ready_refreshed = reader_delay.poll_ready(2_000, 16).await.unwrap();
  assert_eq!(ready_refreshed.len(), 2);
  assert!(ready_refreshed.iter().any(|it| it.event.event_id == 80_000));
}
