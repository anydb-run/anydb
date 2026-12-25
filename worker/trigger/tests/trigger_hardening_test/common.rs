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

pub(super) fn tenant_main_prefix(tenant_id: TenantId, table_id: TableId) -> Vec<u8> {
  let mut out = Vec::with_capacity(19);
  out.push(b's');
  out.push(8);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.extend_from_slice(&table_id.get().to_be_bytes());
  out.push(b'r');
  out
}

pub(super) fn tenant_row_key(tenant_id: TenantId, table_id: TableId, pk: &[u8]) -> Vec<u8> {
  let mut out = tenant_main_prefix(tenant_id, table_id);
  out.extend_from_slice(pk);
  out
}

pub(super) fn decode_row_key(key: &[u8]) -> Option<(TenantId, TableId)> {
  if key.len() < 19 || key[0] != b's' || key[1] != 8 || key[18] != b'r' {
    return None;
  }
  let tenant_id = TenantId::new(u64::from_be_bytes(key[2..10].try_into().ok()?))?;
  let table_id = TableId::new(u64::from_be_bytes(key[10..18].try_into().ok()?));
  Some((tenant_id, table_id))
}

pub(super) fn prefix_upper(prefix: &[u8]) -> Option<Vec<u8>> {
  let pos = prefix.iter().rposition(|&byte| byte < u8::MAX)?;
  let mut upper = prefix[..=pos].to_vec();
  upper[pos] += 1;
  Some(upper)
}

pub(super) struct CountingInvoker {
  pub(super) outcome_li: Rc<RefCell<Vec<TriggerOutcome>>>,
  pub(super) batch_reply_cnt: Cell<usize>,
  pub(super) call_cnt: Rc<Cell<usize>>,
}

impl WorkerInvoker for CountingInvoker {
  async fn invoke_trigger(&self, _path: &FnPath, _event: &TriggerEvent) -> TriggerOutcome {
    self.call_cnt.set(self.call_cnt.get() + 1);
    self
      .outcome_li
      .borrow()
      .first()
      .cloned()
      .unwrap_or(TriggerOutcome::Ack)
  }

  async fn invoke_trigger_batch(
    &self,
    _path: &FnPath,
    event_li: &[TriggerEvent],
  ) -> Vec<TriggerOutcome> {
    self.call_cnt.set(self.call_cnt.get() + event_li.len());
    let wanted = self.batch_reply_cnt.get();
    let src_li = self.outcome_li.borrow().clone();
    if wanted == 0 {
      return Vec::new();
    }
    let mut out = Vec::new();
    for i in 0..event_li.len().min(wanted) {
      out.push(src_li.get(i).cloned().unwrap_or(TriggerOutcome::Ack));
    }
    out
  }
}

pub(super) struct RecordingErrorSink {
  pub(super) fail: Cell<bool>,
  pub(super) rec_li: Rc<RefCell<Vec<ErrorRecord>>>,
}

impl ErrorSink for RecordingErrorSink {
  async fn record_error(&self, rec: ErrorRecord) -> WorkerResult<()> {
    if self.fail.get() {
      return Err(WorkerErr::Db(Box::from("error table unavailable")));
    }
    self.rec_li.borrow_mut().push(rec);
    Ok(())
  }
}

pub(super) fn sample_item(
  event_id: u64,
  path: &str,
  max_attempts: u32,
  base_backoff_ms: u64,
) -> OutboxItem {
  OutboxItem {
    event: TriggerEvent {
      event_id,
      source: EngineId::PG,
      origin_tenant_id: TenantId::new(7).expect("tenant"),
      runner_tenant_id: TenantId::new(7).expect("tenant"),
      trace_id: 1,
      hop_depth: 0,
      truncated: false,
      locator: None,
      source_path: Box::from("pg/ops/cert/cert"),
      event_kind: Box::from("insert"),
      ts: HlcTs::new(1000, 0),
      attempt: 1,
      payload: b"{}".to_vec(),
    },
    tenant_id: TenantId::new(7).expect("tenant"),
    target_path: FnPath::parse_single(TenantId::new(7).unwrap(), path, None).unwrap(),
    is_alert_rule: false,
    next_attempt_ms: 1000,
    max_attempts,
    base_backoff_ms,
  }
}

pub(super) struct WakeClock {
  pub(super) now_ms: Cell<u64>,
  wait_cnt: Cell<u32>,
  pub(super) wait_due_li: RefCell<Vec<Option<u64>>>,
  jump_to_due: Cell<bool>,
}

impl TriggerClock for WakeClock {
  fn now_ms(&self) -> u64 {
    self.now_ms.get()
  }
}

impl TriggerWake for WakeClock {
  async fn wait(&self, due_ms: Option<u64>, _now_ms: u64) {
    self.wait_cnt.set(self.wait_cnt.get() + 1);
    self.wait_due_li.borrow_mut().push(due_ms);
    if self.jump_to_due.get()
      && let Some(due) = due_ms
    {
      self.now_ms.set(due);
    }
  }
}

pub(super) struct MockLoader {
  pub(super) bundle: WorkerBundle,
  pub(super) load_cnt: Rc<Cell<usize>>,
}

impl BundleLoader for MockLoader {
  async fn load_bundle(&self, _path: &FnPath) -> WorkerResult<WorkerBundle> {
    self.load_cnt.set(self.load_cnt.get() + 1);
    Ok(self.bundle.clone())
  }
}

pub(super) struct MockEngine {
  seen_li: Rc<RefCell<Vec<usize>>>,
}

impl WorkerEngine for MockEngine {
  fn preload(&mut self, _bundle: &WorkerBundle) -> WorkerResult<()> {
    Ok(())
  }

  fn evict(&mut self, _tenant_id: TenantId, _module: &str) -> usize {
    0
  }

  fn set_mem_budget(&mut self, _budget_byte: usize) {}

  fn stats(&self) -> EngineStats {
    EngineStats::default()
  }

  async fn call_fetch<H: WorkerHost>(
    &mut self,
    _bundle: &WorkerBundle,
    _req: WorkerReq,
    _host: &H,
  ) -> WorkerResult<WorkerRes> {
    Ok(WorkerRes {
      status: 200,
      header_li: Vec::new(),
      body: Vec::new(),
    })
  }

  async fn call_scheduled<H: WorkerHost>(
    &mut self,
    _bundle: &WorkerBundle,
    _event: &ScheduledEvent,
    _host: &H,
  ) -> WorkerResult<()> {
    Ok(())
  }

  async fn call_trigger_batch<H: WorkerHost>(
    &mut self,
    _bundle: &WorkerBundle,
    event_li: &[TriggerEvent],
    _host: &H,
  ) -> WorkerResult<Vec<TriggerOutcome>> {
    self.seen_li.borrow_mut().push(event_li.len());
    Ok(event_li.iter().map(|_| TriggerOutcome::Ack).collect())
  }
}

pub(super) struct FailErrorTxn {
  pub(super) inner: <MemKvStore as KvStore>::Txn,
  pub(super) fail: Rc<Cell<bool>>,
  touches_error: bool,
  yield_before_commit: bool,
  fail_commit: bool,
}

impl KvTxn for FailErrorTxn {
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
    if decode_row_key(&key).is_some_and(|(_, table_id)| table_id == sys_table_id::TRIGGER_ERROR) {
      self.touches_error = true;
    }
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if decode_row_key(&key).is_some_and(|(_, table_id)| table_id == sys_table_id::TRIGGER_ERROR) {
      self.touches_error = true;
    }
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

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    if self.yield_before_commit {
      let mut yielded = false;
      poll_fn(|cx| {
        if !yielded {
          yielded = true;
          cx.waker().wake_by_ref();
          Poll::Pending
        } else {
          Poll::Ready(())
        }
      })
      .await;
    }
    if self.fail_commit || (self.fail.get() && self.touches_error) {
      return Err(KvErr::Unavailable(Box::from(
        "injected trigger_error failure",
      )));
    }
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

#[derive(Clone)]
pub(super) struct FailErrorStore {
  pub(super) inner: MemKvStore,
  pub(super) fail: Rc<Cell<bool>>,
  pub(super) yield_nth_outbox_commit: Rc<Cell<usize>>,
  pub(super) fail_nth_outbox_commit: Rc<Cell<usize>>,
}

impl FailErrorStore {
  pub(super) fn new(inner: MemKvStore, fail: Rc<Cell<bool>>) -> Self {
    Self {
      inner,
      fail,
      yield_nth_outbox_commit: Rc::new(Cell::new(0)),
      fail_nth_outbox_commit: Rc::new(Cell::new(0)),
    }
  }
}

impl KvStore for FailErrorStore {
  type Txn = FailErrorTxn;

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
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    let touches_error = item_li.iter().any(|item| {
      matches!(item.op, WriteOp::Put(_))
        && decode_row_key(&item.key)
          .is_some_and(|(_, table_id)| table_id == sys_table_id::TRIGGER_ERROR)
    });
    if self.fail.get() && touches_error {
      return Err(KvErr::Unavailable(Box::from(
        "injected trigger_error failure",
      )));
    }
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
    let yield_n = self.yield_nth_outbox_commit.get();
    let yield_before_commit = if yield_n > 0 {
      self.yield_nth_outbox_commit.set(yield_n - 1);
      yield_n == 1
    } else {
      false
    };
    let fail_n = self.fail_nth_outbox_commit.get();
    let fail_commit = if fail_n > 0 {
      self.fail_nth_outbox_commit.set(fail_n - 1);
      fail_n == 1
    } else {
      false
    };
    Ok(FailErrorTxn {
      inner,
      fail: Rc::clone(&self.fail),
      touches_error: false,
      yield_before_commit,
      fail_commit,
    })
  }
}

pub(super) async fn write_raw_outbox_entry(
  kv: &MemKvStore,
  shard_tenant: TenantId,
  row_tenant_id: u64,
  event_id: u64,
  env: &OutboxEnvelope,
) {
  let entry = OutboxEntry {
    next_attempt_ms: 100,
    event_id,
    tenant_id: row_tenant_id,
    rule_id: 1,
    hop_depth: 0,
    attempt: 1,
    payload: Vec::new(),
    truncated: false,
    enqueued_ms: 100,
    claim_owner: 0,
    claim_gen: 0,
  }
  .with_envelope(env);
  let handle = entry.key().to_handle();
  let mut val = Vec::new();
  let mut builder = RowBuilder::new(&mut val);
  entry.encode(&mut builder).unwrap();
  let key = tenant_row_key(shard_tenant, sys_table_id::OUTBOX, handle.as_slice());
  let mut txn = kv.begin(None).await.unwrap();
  txn.put(key, val).unwrap();
  txn
    .commit(&[kv.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();
}
