//! GV3_35 regression tests: transaction-free LATEST outbox probes and dirty tenant hints.

use std::{cell::Cell, rc::Rc};

use anydb_mock_kv::spi::MemKvStore;
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, EngineId, Epoch, TenantId};
use anydb_spi_worker::{FnPath, TriggerEvent};
use anydb_worker_trigger::{KvTriggerOutbox, OutboxItem, TriggerOutbox};
use hlc_clock::HlcTs;

const TENANT_CNT: u64 = 1_000;

#[derive(Default)]
struct ProbeStats {
  begin_cnt: Cell<usize>,
  scan_cnt: Cell<usize>,
}

impl ProbeStats {
  fn reset(&self) {
    self.begin_cnt.set(0);
    self.scan_cnt.set(0);
  }
}

#[derive(Clone)]
struct CountingKvStore {
  inner: MemKvStore,
  stats: Rc<ProbeStats>,
}

impl CountingKvStore {
  fn new() -> Self {
    Self {
      inner: MemKvStore::new(),
      stats: Rc::new(ProbeStats::default()),
    }
  }
}

struct CountingKvTxn<T> {
  inner: T,
  stats: Rc<ProbeStats>,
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
    self.stats.scan_cnt.set(self.stats.scan_cnt.get() + 1);
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.stats.scan_cnt.set(self.stats.scan_cnt.get() + 1);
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

impl KvStore for CountingKvStore {
  type Txn = CountingKvTxn<<MemKvStore as KvStore>::Txn>;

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
    self.stats.scan_cnt.set(self.stats.scan_cnt.get() + 1);
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.stats.scan_cnt.set(self.stats.scan_cnt.get() + 1);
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
    self.stats.begin_cnt.set(self.stats.begin_cnt.get() + 1);
    let inner = self.inner.begin(deadline).await?;
    Ok(CountingKvTxn {
      inner,
      stats: Rc::clone(&self.stats),
    })
  }
}

fn tenant_li() -> Vec<TenantId> {
  (1..=TENANT_CNT)
    .filter_map(TenantId::new)
    .collect::<Vec<_>>()
}

fn make_item(tenant_id: TenantId, event_id: u64, next_attempt_ms: u64) -> OutboxItem {
  OutboxItem {
    event: TriggerEvent {
      event_id,
      source: EngineId::PG,
      origin_tenant_id: tenant_id,
      runner_tenant_id: tenant_id,
      trace_id: event_id,
      hop_depth: 0,
      truncated: false,
      locator: None,
      source_path: Box::from("pg/ops/cert/cert"),
      event_kind: Box::from("insert"),
      ts: HlcTs::new(next_attempt_ms, 0),
      attempt: 1,
      payload: b"{}".to_vec(),
    },
    tenant_id,
    target_path: FnPath::parse_single(tenant_id, "ops/cert", None).expect("path"),
    is_alert_rule: false,
    next_attempt_ms,
    max_attempts: 3,
    base_backoff_ms: 100,
  }
}

#[hio::test]
async fn gv3_35_idle_tenants_next_due_ms_opens_zero_transactions() {
  let kv = CountingKvStore::new();
  let outbox = KvTriggerOutbox::with_tenants(kv.clone(), tenant_li());

  assert_eq!(outbox.next_due_ms().await.expect("due"), None);
  assert_eq!(
    kv.stats.begin_cnt.get(),
    0,
    "LATEST probes must never open a kv.begin transaction"
  );
  assert!(
    kv.stats.scan_cnt.get() >= TENANT_CNT as usize,
    "cold probe reads one head key per tenant, saw {} scans",
    kv.stats.scan_cnt.get()
  );
  assert!(outbox.poll_ready(1_000, 16).await.expect("poll").is_empty());
  assert_eq!(kv.stats.begin_cnt.get(), 0, "poll_ready skips idle tenants");

  kv.stats.reset();
  for _ in 0..10 {
    assert_eq!(outbox.next_due_ms().await.expect("due"), None);
    assert!(outbox.poll_ready(1_000, 16).await.expect("poll").is_empty());
  }
  assert_eq!(
    kv.stats.scan_cnt.get(),
    0,
    "steady-state due probes must reuse cached tenant heads"
  );
  assert_eq!(kv.stats.begin_cnt.get(), 0);
}

#[hio::test]
async fn gv3_35_future_rows_report_min_due_without_transactions() {
  let kv = CountingKvStore::new();
  let tenants = tenant_li();
  let outbox = KvTriggerOutbox::with_tenants(kv.clone(), tenants.clone());
  let mut txn = kv.begin(None).await.expect("begin");
  for (idx, &tenant_id) in tenants.iter().enumerate() {
    let offset = u64::try_from(idx).expect("offset");
    let item = make_item(tenant_id, 90_000 + offset, 20_000 + offset);
    outbox.enqueue_in_txn(&mut txn, &item).expect("enqueue");
  }
  txn
    .commit(&[kv.shard_fence(b"outbox").expect("fence")], None)
    .await
    .expect("commit");

  kv.stats.reset();
  assert_eq!(outbox.next_due_ms().await.expect("due"), Some(20_000));
  assert_eq!(
    kv.stats.begin_cnt.get(),
    0,
    "next_due_ms must not open a kv.begin transaction for future rows"
  );
  assert!(
    kv.stats.scan_cnt.get() >= TENANT_CNT as usize,
    "cold probe reads one head key per tenant, saw {} scans",
    kv.stats.scan_cnt.get()
  );

  kv.stats.reset();
  for _ in 0..10 {
    assert_eq!(outbox.next_due_ms().await.expect("due"), Some(20_000));
  }
  assert_eq!(
    kv.stats.scan_cnt.get(),
    0,
    "10 steady-state due probes must issue zero backend KV scans"
  );
  assert_eq!(kv.stats.begin_cnt.get(), 0);

  // Claiming the head row invalidates only that tenant hint on the next probe.
  let ready = outbox.poll_ready(20_000, 16).await.expect("poll");
  assert_eq!(ready.len(), 1);
  assert_eq!(ready[0].next_attempt_ms, 20_000);
  let claim = outbox
    .claim(&ready[0], 20_000, 5_000)
    .await
    .expect("claim")
    .expect("claimed");
  assert_eq!(claim.next_attempt_ms, 25_000);
  kv.stats.reset();
  assert_eq!(outbox.next_due_ms().await.expect("due"), Some(20_001));
  assert_eq!(
    kv.stats.scan_cnt.get(),
    1,
    "only the claimed tenant hint refreshes, saw {} scans",
    kv.stats.scan_cnt.get()
  );
}
