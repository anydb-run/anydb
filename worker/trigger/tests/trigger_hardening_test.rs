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

fn tenant_main_prefix(tenant_id: TenantId, table_id: TableId) -> Vec<u8> {
  let mut out = Vec::with_capacity(19);
  out.push(b's');
  out.push(8);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.extend_from_slice(&table_id.get().to_be_bytes());
  out.push(b'r');
  out
}

fn tenant_row_key(tenant_id: TenantId, table_id: TableId, pk: &[u8]) -> Vec<u8> {
  let mut out = tenant_main_prefix(tenant_id, table_id);
  out.extend_from_slice(pk);
  out
}

fn decode_row_key(key: &[u8]) -> Option<(TenantId, TableId)> {
  if key.len() < 19 || key[0] != b's' || key[1] != 8 || key[18] != b'r' {
    return None;
  }
  let tenant_id = TenantId::new(u64::from_be_bytes(key[2..10].try_into().ok()?))?;
  let table_id = TableId::new(u64::from_be_bytes(key[10..18].try_into().ok()?));
  Some((tenant_id, table_id))
}

fn prefix_upper(prefix: &[u8]) -> Option<Vec<u8>> {
  let pos = prefix.iter().rposition(|&byte| byte < u8::MAX)?;
  let mut upper = prefix[..=pos].to_vec();
  upper[pos] += 1;
  Some(upper)
}

struct CountingInvoker {
  outcome_li: Rc<RefCell<Vec<TriggerOutcome>>>,
  batch_reply_cnt: Cell<usize>,
  call_cnt: Rc<Cell<usize>>,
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

struct RecordingErrorSink {
  fail: Cell<bool>,
  rec_li: Rc<RefCell<Vec<ErrorRecord>>>,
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

fn sample_item(event_id: u64, path: &str, max_attempts: u32, base_backoff_ms: u64) -> OutboxItem {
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

#[hio::test]
async fn short_reply_never_acknowledges_missing_events() {
  let kv = MemKvStore::new();
  let outbox = KvTriggerOutbox::new(kv.clone());
  let mut txn = kv.begin(None).await.unwrap();
  outbox
    .enqueue_in_txn(&mut txn, &sample_item(1, "/ops/cert/dispatch", 3, 100))
    .unwrap();
  outbox
    .enqueue_in_txn(&mut txn, &sample_item(2, "/ops/cert/dispatch", 3, 100))
    .unwrap();
  txn
    .commit(&[kv.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();
  let outcome_li = Rc::new(RefCell::new(vec![TriggerOutcome::Ack]));
  let call_cnt = Rc::new(Cell::new(0));
  let disp = TriggerDispatcher::new(
    outbox.clone(),
    CountingInvoker {
      outcome_li,
      batch_reply_cnt: Cell::new(1),
      call_cnt: Rc::clone(&call_cnt),
    },
    RecordingErrorSink {
      fail: Cell::new(false),
      rec_li: Rc::new(RefCell::new(Vec::new())),
    },
  );
  let stats = disp.dispatch_once(1000, 10).await.unwrap();
  assert_eq!(stats.delivered, 1);
  assert_eq!(stats.retried, 1);
  assert_eq!(stats.terminal_failed, 0);
  assert_eq!(call_cnt.get(), 2);
  // The second item must remain pending rather than be acknowledged by the short reply.
  let next_due = outbox.next_due_ms().await.unwrap();
  assert_eq!(next_due, Some(1100));
  let second = disp.dispatch_once(1100, 10).await.unwrap();
  assert_eq!(second.polled, 1);
}

#[hio::test]
async fn error_sink_failure_keeps_item_pending_and_restart_writes_once() {
  let kv = MemKvStore::new();
  let outbox = KvTriggerOutbox::new(kv.clone()).with_external_error_sink();
  let mut txn = kv.begin(None).await.unwrap();
  outbox
    .enqueue_in_txn(&mut txn, &sample_item(9, "/ops/cert/dispatch", 1, 100))
    .unwrap();
  txn
    .commit(&[kv.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();
  let rec_li = Rc::new(RefCell::new(Vec::new()));
  let disp = TriggerDispatcher::new(
    outbox.clone(),
    CountingInvoker {
      outcome_li: Rc::new(RefCell::new(vec![TriggerOutcome::Reject {
        code: Box::from("BAD_EVENT"),
        msg: Box::from("invalid payload"),
      }])),
      batch_reply_cnt: Cell::new(1),
      call_cnt: Rc::new(Cell::new(0)),
    },
    RecordingErrorSink {
      fail: Cell::new(true),
      rec_li: Rc::clone(&rec_li),
    },
  );
  let failed = disp.dispatch_once(1000, 10).await;
  assert!(
    matches!(failed, Err(TriggerErr::Store(ref msg)) if msg.contains("error table unavailable"))
  );
  let next_due = outbox.next_due_ms().await.unwrap().expect("pending item");
  assert!(next_due > 1000);
  assert!(rec_li.borrow().is_empty());

  // Simulate a process restart with a fresh outbox and dispatcher over the same KV store.
  let restarted = TriggerDispatcher::new(
    KvTriggerOutbox::new(kv.clone()).with_external_error_sink(),
    CountingInvoker {
      outcome_li: Rc::new(RefCell::new(vec![TriggerOutcome::Reject {
        code: Box::from("BAD_EVENT"),
        msg: Box::from("invalid payload"),
      }])),
      batch_reply_cnt: Cell::new(1),
      call_cnt: Rc::new(Cell::new(0)),
    },
    RecordingErrorSink {
      fail: Cell::new(false),
      rec_li: Rc::clone(&rec_li),
    },
  );
  let stats = restarted.dispatch_once(next_due, 10).await.unwrap();
  assert_eq!(stats.terminal_failed, 1);
  assert_eq!(rec_li.borrow().len(), 1);
  assert_eq!(
    KvTriggerOutbox::new(kv.clone())
      .next_due_ms()
      .await
      .unwrap(),
    None
  );
  let again = restarted.dispatch_once(1000, 10).await.unwrap();
  assert_eq!(again.polled, 0);
  assert_eq!(rec_li.borrow().len(), 1);
}

#[hio::test]
async fn ten_thousand_distinct_paths_group_in_linear_time() {
  let kv = MemKvStore::new();
  let outbox = KvTriggerOutbox::new(kv.clone());
  let mut txn = kv.begin(None).await.unwrap();
  for id in 1..=10_000_u64 {
    outbox
      .enqueue_in_txn(&mut txn, &sample_item(id, &format!("/m/{id}"), 1, 100))
      .unwrap();
  }
  txn
    .commit(&[kv.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();
  let disp = TriggerDispatcher::new(
    outbox,
    CountingInvoker {
      outcome_li: Rc::new(RefCell::new(vec![TriggerOutcome::Ack])),
      batch_reply_cnt: Cell::new(1),
      call_cnt: Rc::new(Cell::new(0)),
    },
    RecordingErrorSink {
      fail: Cell::new(false),
      rec_li: Rc::new(RefCell::new(Vec::new())),
    },
  );
  let started = Instant::now();
  let stats = disp.dispatch_once(1000, 10_000).await.unwrap();
  let elapsed = started.elapsed();
  assert_eq!(stats.polled, 10_000);
  assert_eq!(stats.delivered, 10_000);
  assert!(elapsed < Duration::from_secs(5));
}

struct WakeClock {
  now_ms: Cell<u64>,
  wait_cnt: Cell<u32>,
  wait_due_li: RefCell<Vec<Option<u64>>>,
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

#[hio::test]
async fn event_driven_loop_stays_idle_without_polling() {
  let kv = MemKvStore::new();
  let outbox = KvTriggerOutbox::new(kv.clone());
  let call_cnt = Rc::new(Cell::new(0));
  let disp = TriggerDispatcher::new(
    outbox.clone(),
    CountingInvoker {
      outcome_li: Rc::new(RefCell::new(vec![TriggerOutcome::Ack])),
      batch_reply_cnt: Cell::new(1),
      call_cnt: Rc::clone(&call_cnt),
    },
    RecordingErrorSink {
      fail: Cell::new(false),
      rec_li: Rc::new(RefCell::new(Vec::new())),
    },
  );
  let loop_runner = TriggerLoop::new(disp);
  let wake = WakeClock {
    now_ms: Cell::new(1000),
    wait_cnt: Cell::new(0),
    wait_due_li: RefCell::new(Vec::new()),
    jump_to_due: Cell::new(true),
  };
  let idle = loop_runner.step(&wake, 10).await.unwrap();
  assert!(idle.is_none());
  assert_eq!(call_cnt.get(), 0);
  assert_eq!(wake.wait_cnt.get(), 1);
  assert_eq!(wake.wait_due_li.borrow().as_slice(), &[None]);

  // Set due time to 5000 so the wake timer advances the simulated clock.
  let mut item = sample_item(5, "/ops/cert/dispatch", 1, 100);
  item.next_attempt_ms = 5000;
  let mut txn = kv.begin(None).await.unwrap();
  outbox.enqueue_in_txn(&mut txn, &item).unwrap();
  txn
    .commit(&[kv.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();
  outbox.notify_tenant_committed(item.event.origin_tenant_id);
  let next = loop_runner.step(&wake, 10).await.unwrap();
  assert!(next.is_some());
  assert_eq!(call_cnt.get(), 1);
  assert_eq!(wake.wait_due_li.borrow().as_slice(), &[None, Some(5000)]);
}

struct MockLoader {
  bundle: WorkerBundle,
  load_cnt: Rc<Cell<usize>>,
}

impl BundleLoader for MockLoader {
  async fn load_bundle(&self, _path: &FnPath) -> WorkerResult<WorkerBundle> {
    self.load_cnt.set(self.load_cnt.get() + 1);
    Ok(self.bundle.clone())
  }
}

struct MockEngine {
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

#[hio::test]
async fn engine_invoker_loads_bundle_once_and_batches_events() {
  let seen_li = Rc::new(RefCell::new(Vec::new()));
  let load_cnt = Rc::new(Cell::new(0));
  let bundle = WorkerBundle {
    path: FnPath::parse_single(TenantId::new(7).unwrap(), "ops/cert", Some("etag-1")).unwrap(),
    compat_date: Box::from("2026-01-01"),
    compat_flag_li: Vec::new(),
    entry: Box::from("index.js"),
    chunk_li: vec![WorkerChunk {
      path: Box::from("index.js"),
      kind: WorkerChunkKind::Esm,
      data: b"export default {}".to_vec(),
    }],
    db_binding_li: Vec::new(),
    bucket_binding_li: Vec::new(),
    email_binding_li: Vec::new(),
    env_var_li: Vec::new(),
    quota: WorkerQuota::default(),
  };
  let invoker = EngineInvoker::new(
    MockEngine {
      seen_li: Rc::clone(&seen_li),
    },
    NoopWorkerHost,
    MockLoader {
      bundle,
      load_cnt: Rc::clone(&load_cnt),
    },
  );
  let path = FnPath::parse_single(TenantId::new(7).unwrap(), "ops/cert", None).unwrap();
  let event_li = vec![
    TriggerEvent {
      event_id: 1,
      source: EngineId::PG,
      origin_tenant_id: TenantId::new(7).expect("tenant"),
      runner_tenant_id: TenantId::new(7).expect("tenant"),
      trace_id: 1,
      hop_depth: 0,
      truncated: false,
      locator: None,
      source_path: Box::from("t"),
      event_kind: Box::from("insert"),
      ts: HlcTs::new(1, 0),
      attempt: 1,
      payload: Vec::new(),
    },
    TriggerEvent {
      event_id: 2,
      source: EngineId::PG,
      origin_tenant_id: TenantId::new(7).expect("tenant"),
      runner_tenant_id: TenantId::new(7).expect("tenant"),
      trace_id: 1,
      hop_depth: 0,
      truncated: false,
      locator: None,
      source_path: Box::from("t"),
      event_kind: Box::from("insert"),
      ts: HlcTs::new(2, 0),
      attempt: 1,
      payload: Vec::new(),
    },
  ];
  let outcomes = invoker.invoke_trigger_batch(&path, &event_li).await;
  assert_eq!(outcomes, vec![TriggerOutcome::Ack, TriggerOutcome::Ack]);
  assert_eq!(load_cnt.get(), 1);
  assert_eq!(seen_li.borrow().as_slice(), &[2]);
}

struct FailErrorTxn {
  inner: <MemKvStore as KvStore>::Txn,
  fail: Rc<Cell<bool>>,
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
struct FailErrorStore {
  inner: MemKvStore,
  fail: Rc<Cell<bool>>,
  yield_nth_outbox_commit: Rc<Cell<usize>>,
  fail_nth_outbox_commit: Rc<Cell<usize>>,
}

impl FailErrorStore {
  fn new(inner: MemKvStore, fail: Rc<Cell<bool>>) -> Self {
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

#[hio::test]
async fn atomic_terminal_error_failure_keeps_pending_and_restart_writes_once() {
  let inner = MemKvStore::new();
  let fail = Rc::new(Cell::new(true));
  let store = FailErrorStore::new(inner.clone(), Rc::clone(&fail));
  let outbox = KvTriggerOutbox::new(store.clone());
  let mut txn = store.begin(None).await.unwrap();
  outbox
    .enqueue_in_txn(&mut txn, &sample_item(33, "/ops/cert/dispatch", 1, 100))
    .unwrap();
  txn
    .commit(&[store.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();
  let reject = TriggerOutcome::Reject {
    code: Box::from("BAD_EVENT"),
    msg: Box::from("invalid payload"),
  };
  let disp = TriggerDispatcher::new(
    outbox.clone(),
    CountingInvoker {
      outcome_li: Rc::new(RefCell::new(vec![reject.clone()])),
      batch_reply_cnt: Cell::new(1),
      call_cnt: Rc::new(Cell::new(0)),
    },
    RecordingErrorSink {
      fail: Cell::new(false),
      rec_li: Rc::new(RefCell::new(Vec::new())),
    },
  );
  assert!(disp.dispatch_once(1000, 10).await.is_err());
  let next_due = outbox.next_due_ms().await.unwrap().expect("pending item");
  assert!(next_due > 1000);
  let tenant = TenantId::new(7).expect("tenant");
  let err_prefix = tenant_main_prefix(tenant, sys_table_id::TRIGGER_ERROR);
  let err_end = prefix_upper(&err_prefix).unwrap();
  let empty_rows = inner
    .scan(
      &KeyRange::forward(err_prefix.clone(), err_end.clone(), 10),
      None,
      None,
    )
    .await
    .unwrap();
  assert!(empty_rows.is_empty());

  fail.set(false);
  let restarted = TriggerDispatcher::new(
    KvTriggerOutbox::new(store.clone()),
    CountingInvoker {
      outcome_li: Rc::new(RefCell::new(vec![reject])),
      batch_reply_cnt: Cell::new(1),
      call_cnt: Rc::new(Cell::new(0)),
    },
    RecordingErrorSink {
      fail: Cell::new(false),
      rec_li: Rc::new(RefCell::new(Vec::new())),
    },
  );
  let stats = restarted.dispatch_once(next_due, 10).await.unwrap();
  assert_eq!(stats.terminal_failed, 1);
  let rows = inner
    .scan(&KeyRange::forward(err_prefix, err_end, 10), None, None)
    .await
    .unwrap();
  assert_eq!(rows.len(), 1);
  assert!(String::from_utf8_lossy(&rows[0].val).contains("BAD_EVENT"));
  let (decoded_tenant, decoded_table) = decode_row_key(&rows[0].key).expect("tenant key");
  assert_eq!(decoded_tenant, tenant);
  assert_eq!(decoded_table, sys_table_id::TRIGGER_ERROR);
  assert_eq!(
    KvTriggerOutbox::new(store).next_due_ms().await.unwrap(),
    None
  );
  let again = restarted.dispatch_once(1000, 10).await.unwrap();
  assert_eq!(again.polled, 0);
}

#[hio::test]
async fn outbox_key_is_colocated_in_origin_tenant_shard_with_system_table_encoding() {
  let kv = MemKvStore::new();
  let outbox = KvTriggerOutbox::new(kv.clone());
  let tenant = TenantId::new(7).expect("tenant");
  let item = sample_item(41, "/ops/cert/dispatch", 1, 100);
  let mut txn = kv.begin(None).await.unwrap();
  outbox.enqueue_in_txn(&mut txn, &item).unwrap();
  txn
    .commit(&[kv.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();
  let prefix = tenant_main_prefix(tenant, sys_table_id::OUTBOX);
  let end = prefix_upper(&prefix).unwrap();
  let rows = kv
    .scan(&KeyRange::forward(prefix, end, 10), None, None)
    .await
    .unwrap();
  assert_eq!(rows.len(), 1);
  let entry_probe = OutboxEntry {
    next_attempt_ms: item.next_attempt_ms,
    event_id: item.event.event_id,
    tenant_id: tenant.get(),
    ..OutboxEntry::default()
  };
  let handle = entry_probe.key().to_handle();
  let expected = tenant_row_key(tenant, sys_table_id::OUTBOX, handle.as_slice());
  assert_eq!(rows[0].key, expected);

  let mut scratch = RowScratch::new();
  let entry = decode_static_row_with::<OutboxEntry>(&rows[0].val, &mut scratch).unwrap();
  let env = entry.decode_envelope().unwrap();
  assert_eq!(env.origin_tenant_id, 7);
  assert_eq!(env.runner_tenant_id, 7);
  assert_eq!(env.target_module, "ops/cert/dispatch");
  assert_eq!(env.target_sub_path, "/");
}

#[hio::test]
async fn if34_shared_store_claim_takeover_fences_stale_owner() {
  let kv = MemKvStore::new();
  let ob_a = KvTriggerOutbox::new(kv.clone());
  let ob_b = KvTriggerOutbox::new(kv.clone());
  assert_ne!(ob_a.owner_id(), ob_b.owner_id());

  let mut item = sample_item(91, "/ops/cert/dispatch", 1, 100);
  item.next_attempt_ms = 200;
  let mut txn = kv.begin(None).await.unwrap();
  ob_a.enqueue_in_txn(&mut txn, &item).unwrap();
  txn
    .commit(&[kv.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();

  let ready = ob_a.poll_ready(200, 10).await.unwrap();
  assert_eq!(ready.len(), 1);
  let claim_a = ob_a
    .claim(&ready[0], 200, 50)
    .await
    .unwrap()
    .expect("first owner wins");
  assert_eq!(claim_a.claim_owner, ob_a.owner_id());
  assert_eq!(claim_a.claim_gen, 1);
  assert_eq!(claim_a.next_attempt_ms, 250);

  // Before lease expiry, another outbox instance on the same KV store sees nothing ready
  // and cannot hijack the stale item.
  assert!(ob_b.poll_ready(249, 10).await.unwrap().is_empty());
  assert!(ob_b.claim(&ready[0], 249, 50).await.unwrap().is_none());

  // After lease expiry, second worker polls the updated schedule key and takes over with gen=2.
  let ready_takeover = ob_b.poll_ready(250, 10).await.unwrap();
  assert_eq!(ready_takeover.len(), 1);
  assert_eq!(ready_takeover[0].next_attempt_ms, 250);
  let claim_b = ob_b
    .claim(&ready_takeover[0], 250, 50)
    .await
    .unwrap()
    .expect("second owner takes over after expiry");
  assert_eq!(claim_b.claim_owner, ob_b.owner_id());
  assert_eq!(claim_b.claim_gen, 2);

  // Stale owner is fenced on ack, reschedule, and complete_terminal.
  assert!(matches!(
    ob_a.ack(&claim_a).await,
    Err(TriggerErr::ClaimFenced)
  ));
  assert!(matches!(
    ob_a.reschedule(&claim_a, &item, 999, 2).await,
    Err(TriggerErr::ClaimFenced)
  ));
  let err_rec = ErrorRecord {
    event_id: item.event.event_id,
    tenant_id: item.tenant_id,
    target_path: item.target_path.module.clone(),
    err_code: Box::from("STALE"),
    err_msg: Box::from("stale"),
    ts: HlcTs::new(260, 0),
    attempt: 1,
  };
  assert!(matches!(
    ob_a.complete_terminal(&claim_a, &err_rec).await,
    Err(TriggerErr::ClaimFenced)
  ));

  // Active lease holder can complete cleanly, and double-ack is fenced.
  ob_b.ack(&claim_b).await.unwrap();
  assert!(matches!(
    ob_b.ack(&claim_b).await,
    Err(TriggerErr::ClaimFenced)
  ));
  assert_eq!(ob_b.next_due_ms().await.unwrap(), None);
}

#[hio::test]
async fn if34_poll_ready_and_next_due_skip_unrelated_user_tables() {
  let kv = MemKvStore::new();
  let outbox = KvTriggerOutbox::new(kv.clone());
  let tenant_a = TenantId::new(11).unwrap();
  let tenant_b = TenantId::new(22).unwrap();
  let user_table = TableId::new(4096);

  // Populate non-outbox tenant tables in [b's', b't') keyspace to ensure tenant discovery seeks past them.
  let mut txn = kv.begin(None).await.unwrap();
  for i in 0_u64..20 {
    let key = tenant_row_key(tenant_a, user_table, &i.to_be_bytes());
    txn.put(key, vec![1, 2, 3]).unwrap();
  }
  let mut delayed = sample_item(301, "/ops/cert/dispatch", 1, 500);
  delayed.next_attempt_ms = 500;
  delayed.event.origin_tenant_id = tenant_b;
  delayed.event.runner_tenant_id = tenant_b;
  delayed.tenant_id = tenant_b;
  delayed.target_path = FnPath::parse_single(tenant_b, "/ops/cert/dispatch", None).unwrap();
  outbox.enqueue_in_txn(&mut txn, &delayed).unwrap();

  let mut immediate = sample_item(302, "/ops/cert/dispatch", 1, 100);
  immediate.next_attempt_ms = 100;
  immediate.event.origin_tenant_id = tenant_a;
  immediate.event.runner_tenant_id = tenant_a;
  immediate.tenant_id = tenant_a;
  immediate.target_path = FnPath::parse_single(tenant_a, "/ops/cert/dispatch", None).unwrap();
  outbox.enqueue_in_txn(&mut txn, &immediate).unwrap();
  txn
    .commit(&[kv.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();

  assert_eq!(outbox.next_due_ms().await.unwrap(), Some(100));
  let ready_100 = outbox.poll_ready(100, 10).await.unwrap();
  assert_eq!(ready_100.len(), 1);
  assert_eq!(ready_100[0].event.event_id, 302);

  let claim_imm = outbox.claim(&ready_100[0], 100, 50).await.unwrap().unwrap();
  outbox.ack(&claim_imm).await.unwrap();

  assert_eq!(outbox.next_due_ms().await.unwrap(), Some(500));
  assert!(outbox.poll_ready(499, 10).await.unwrap().is_empty());
  let ready_500 = outbox.poll_ready(500, 10).await.unwrap();
  assert_eq!(ready_500.len(), 1);
  assert_eq!(ready_500[0].event.event_id, 301);
}

#[hio::test]
async fn if34_future_drop_before_commit_and_before_ack_allows_same_instance_recovery() {
  let inner = MemKvStore::new();
  let store = FailErrorStore::new(inner.clone(), Rc::new(Cell::new(false)));
  let outbox = KvTriggerOutbox::new(store.clone());
  let call_cnt = Rc::new(Cell::new(0));
  let disp = TriggerDispatcher::new(
    outbox.clone(),
    CountingInvoker {
      outcome_li: Rc::new(RefCell::new(vec![TriggerOutcome::Ack])),
      batch_reply_cnt: Cell::new(1),
      call_cnt: Rc::clone(&call_cnt),
    },
    RecordingErrorSink {
      fail: Cell::new(false),
      rec_li: Rc::new(RefCell::new(Vec::new())),
    },
  )
  .with_lease_ms(50);

  let mut item1 = sample_item(501, "/ops/cert/dispatch", 1, 100);
  item1.next_attempt_ms = 1000;
  let mut txn = inner.begin(None).await.unwrap();
  outbox.enqueue_in_txn(&mut txn, &item1).unwrap();
  txn
    .commit(&[inner.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();

  // Case A: Suspend and drop dispatch Future BEFORE claim txn commits.
  // 1st begin = poll_ready (rollback), 2nd = claim commit.
  // Same instance must immediately claim & deliver item1 on the next poll.
  store.yield_nth_outbox_commit.set(2);
  {
    let mut fut = pin!(disp.dispatch_once(1000, 10));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
  }
  let s1 = disp.dispatch_once(1000, 10).await.unwrap();
  assert_eq!(s1.delivered, 1);
  assert_eq!(call_cnt.get(), 1);
  assert_eq!(outbox.next_due_ms().await.unwrap(), None);

  // Case B: Suspend and drop dispatch Future AFTER claim commits, BEFORE ack commits.
  // Before lease expiry: no second claim. At lease expiry: same instance re-claims & drains queue.
  let mut item2 = sample_item(502, "/ops/cert/dispatch", 1, 100);
  item2.next_attempt_ms = 2000;
  let mut txn = inner.begin(None).await.unwrap();
  outbox.enqueue_in_txn(&mut txn, &item2).unwrap();
  txn
    .commit(&[inner.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();

  // 1st begin in dispatch_once = poll_ready (read-only rollback), 2nd = claim commit, 3rd = ack commit.
  store.yield_nth_outbox_commit.set(3);
  {
    let mut fut = pin!(disp.dispatch_once(2000, 10));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
  }
  assert_eq!(call_cnt.get(), 2);
  // Before lease expiry (2049 < 2050): item2 is still leased, zero valid claims.
  assert_eq!(disp.dispatch_once(2049, 10).await.unwrap().polled, 0);
  // At lease expiry (2050): same instance re-claims, delivers, and drains queue.
  let s2 = disp.dispatch_once(2050, 10).await.unwrap();
  assert_eq!(s2.delivered, 1);
  assert_eq!(call_cnt.get(), 3);
  assert_eq!(outbox.next_due_ms().await.unwrap(), None);
}

#[hio::test]
async fn if34_partial_batch_claim_failure_recovers_for_100_rounds_with_zero_backlog() {
  let inner = MemKvStore::new();
  let store = FailErrorStore::new(inner.clone(), Rc::new(Cell::new(false)));
  let outbox = KvTriggerOutbox::new(store.clone());
  let call_cnt = Rc::new(Cell::new(0));
  let disp = TriggerDispatcher::new(
    outbox.clone(),
    CountingInvoker {
      outcome_li: Rc::new(RefCell::new(vec![TriggerOutcome::Ack, TriggerOutcome::Ack])),
      batch_reply_cnt: Cell::new(2),
      call_cnt: Rc::clone(&call_cnt),
    },
    RecordingErrorSink {
      fail: Cell::new(false),
      rec_li: Rc::new(RefCell::new(Vec::new())),
    },
  )
  .with_lease_ms(50);

  for round in 0..100_u64 {
    let base_ms = 10_000 + round * 1_000;
    let id1 = round * 2 + 1;
    let id2 = round * 2 + 2;
    let mut item1 = sample_item(id1, "/ops/cert/dispatch", 1, 100);
    item1.next_attempt_ms = base_ms;
    let mut item2 = sample_item(id2, "/ops/cert/dispatch", 1, 100);
    item2.next_attempt_ms = base_ms;

    let mut txn = inner.begin(None).await.unwrap();
    outbox.enqueue_in_txn(&mut txn, &item1).unwrap();
    outbox.enqueue_in_txn(&mut txn, &item2).unwrap();
    txn
      .commit(&[inner.shard_fence(b"outbox").unwrap()], None)
      .await
      .unwrap();

    // 1st begin = poll_ready (no commit), 2nd = 1st item claim (succeeds), 3rd = 2nd item claim (fails).
    store.fail_nth_outbox_commit.set(3);
    let err = disp.dispatch_once(base_ms, 10).await;
    assert!(err.is_err(), "round {round} must propagate 2nd claim error");

    // After 1st item lease expires, the SAME dispatcher instance must recover both with zero backlog.
    let recovered = disp.dispatch_once(base_ms + 50, 10).await.unwrap();
    assert_eq!(recovered.delivered, 2);
    assert_eq!(outbox.next_due_ms().await.unwrap(), None);
  }
}

async fn write_raw_outbox_entry(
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

#[hio::test]
async fn if67_rejects_invalid_origin_runner_and_target_at_outbox_decode_boundary() {
  let parent = TenantId::new(10).unwrap();
  let child = TenantId::new(20).unwrap();
  let valid_env = OutboxEnvelope {
    origin_tenant_id: child.get(),
    runner_tenant_id: parent.get(),
    engine_id: EngineId::SYS.get(),
    source_path: String::from("sys/tenant"),
    event_kind: String::from("create"),
    commit_ts: 100,
    trace_id: 1,
    inline_payload: b"{}".to_vec(),
    locator: Vec::new(),
    target_module: String::from("ops/watch"),
    target_sub_path: String::from("/"),
    target_version: None,
    max_depth: 4,
    max_attempts: 1,
    base_backoff_ms: 100,
    is_alert_rule: false,
  };

  let cases = [
    // 1. origin == 0
    (
      9001_u64,
      child.get(),
      OutboxEnvelope {
        origin_tenant_id: 0,
        ..valid_env.clone()
      },
    ),
    // 2. origin conflicts with shard_tenant
    (
      9002_u64,
      child.get(),
      OutboxEnvelope {
        origin_tenant_id: parent.get(),
        ..valid_env.clone()
      },
    ),
    // 3. runner == 0
    (
      9003_u64,
      child.get(),
      OutboxEnvelope {
        runner_tenant_id: 0,
        ..valid_env.clone()
      },
    ),
    // 4. target_module is empty, slash-only, or contains `..`
    (
      9004_u64,
      child.get(),
      OutboxEnvelope {
        target_module: String::new(),
        ..valid_env.clone()
      },
    ),
    (
      9005_u64,
      child.get(),
      OutboxEnvelope {
        target_module: String::from("///"),
        ..valid_env.clone()
      },
    ),
    (
      9006_u64,
      child.get(),
      OutboxEnvelope {
        target_module: String::from("a/../b"),
        ..valid_env.clone()
      },
    ),
  ];

  for (event_id, row_tenant_id, bad_env) in cases {
    let kv = MemKvStore::new();
    write_raw_outbox_entry(&kv, child, row_tenant_id, event_id, &bad_env).await;
    let outbox = KvTriggerOutbox::new(kv.clone());
    let call_cnt = Rc::new(Cell::new(0));
    let disp = TriggerDispatcher::new(
      outbox,
      CountingInvoker {
        outcome_li: Rc::new(RefCell::new(vec![TriggerOutcome::Ack])),
        batch_reply_cnt: Cell::new(1),
        call_cnt: Rc::clone(&call_cnt),
      },
      RecordingErrorSink {
        fail: Cell::new(false),
        rec_li: Rc::new(RefCell::new(Vec::new())),
      },
    );
    let res = disp.dispatch_once(100, 10).await;
    assert!(matches!(res, Err(TriggerErr::Codec(_))));
    assert_eq!(call_cnt.get(), 0, "invalid row must never invoke worker");

    // Corrupted outbox row must remain untouched (no ack/rewrite).
    let prefix = tenant_main_prefix(child, sys_table_id::OUTBOX);
    let end = prefix_upper(&prefix).unwrap();
    let rows = kv
      .scan(&KeyRange::forward(prefix, end, 10), None, None)
      .await
      .unwrap();
    assert_eq!(rows.len(), 1);
  }

  // Valid cross-tenant subtree subscription (child origin -> parent runner) invokes parent once,
  // and valid self-subscription (child origin -> child runner) invokes child once.
  type CapturedPathLi = Rc<RefCell<Vec<(TenantId, String)>>>;
  let seen_targets: CapturedPathLi = Rc::new(RefCell::new(Vec::new()));
  struct PathCapturingInvoker(CapturedPathLi);
  impl WorkerInvoker for PathCapturingInvoker {
    async fn invoke_trigger(&self, path: &FnPath, _event: &TriggerEvent) -> TriggerOutcome {
      self
        .0
        .borrow_mut()
        .push((path.tenant_id, path.module.as_ref().to_owned()));
      TriggerOutcome::Ack
    }
  }

  let kv = MemKvStore::new();
  write_raw_outbox_entry(&kv, child, child.get(), 9101, &valid_env).await;
  let self_env = OutboxEnvelope {
    runner_tenant_id: child.get(),
    ..valid_env
  };
  write_raw_outbox_entry(&kv, child, child.get(), 9102, &self_env).await;
  let disp = TriggerDispatcher::new(
    KvTriggerOutbox::new(kv.clone()),
    PathCapturingInvoker(Rc::clone(&seen_targets)),
    RecordingErrorSink {
      fail: Cell::new(false),
      rec_li: Rc::new(RefCell::new(Vec::new())),
    },
  );
  let stats = disp.dispatch_once(100, 10).await.unwrap();
  assert_eq!(stats.delivered, 2);
  assert_eq!(
    seen_targets.borrow().as_slice(),
    &[
      (parent, String::from("ops/watch")),
      (child, String::from("ops/watch")),
    ]
  );

  // Round-trip enqueue -> poll_ready -> dispatch with leading/trailing slashes normalizes cleanly.
  seen_targets.borrow_mut().clear();
  let rt_outbox = KvTriggerOutbox::new(kv.clone());
  let mut txn = kv.begin(None).await.unwrap();
  let rt_item = sample_item(9103, "  /ops/cert/roundtrip/  ", 2, 100);
  rt_outbox.enqueue_in_txn(&mut txn, &rt_item).unwrap();
  txn
    .commit(&[kv.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();
  let rt_disp = TriggerDispatcher::new(
    rt_outbox,
    PathCapturingInvoker(Rc::clone(&seen_targets)),
    RecordingErrorSink {
      fail: Cell::new(false),
      rec_li: Rc::new(RefCell::new(Vec::new())),
    },
  );
  let rt_stats = rt_disp.dispatch_once(1000, 10).await.unwrap();
  assert_eq!(rt_stats.delivered, 1);
  assert_eq!(
    seen_targets.borrow().as_slice(),
    &[(
      TenantId::new(7).unwrap(),
      String::from("ops/cert/roundtrip")
    )]
  );
}

#[hio::test]
async fn if40_outbox_scan_reuses_scratch_across_tenants_varlen_and_corrupt_rows() {
  let kv = MemKvStore::new();
  let outbox = KvTriggerOutbox::new(kv.clone());
  let t1 = TenantId::new(31).unwrap();
  let t2 = TenantId::new(32).unwrap();

  let mut txn = kv.begin(None).await.unwrap();
  for idx in 0_u64..120 {
    let tid = if idx % 2 == 0 { t1 } else { t2 };
    let mut item = sample_item(10_000 + idx, "/ops/cert/batch", 2, 100);
    item.event.origin_tenant_id = tid;
    item.event.runner_tenant_id = tid;
    item.tenant_id = tid;
    item.next_attempt_ms = 2000 + idx;
    item.event.payload = vec![b'x'; (idx as usize % 64) + 1];
    item.event.locator = (idx % 3 == 0).then(|| vec![1, 2, 3, 4]);
    item.target_path =
      FnPath::parse_single(tid, "/ops/cert/batch", (idx % 5 == 0).then_some("v1")).unwrap();
    outbox.enqueue_in_txn(&mut txn, &item).unwrap();
  }
  txn
    .commit(&[kv.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();

  assert_eq!(outbox.next_due_ms().await.unwrap(), Some(2000));
  let ready = outbox.poll_ready(2500, 200).await.unwrap();
  assert_eq!(ready.len(), 120);
  for (pos, item) in ready.iter().enumerate() {
    assert_eq!(item.next_attempt_ms, 2000 + pos as u64);
    assert_eq!(item.event.payload.len(), (pos % 64) + 1);
    assert_eq!(
      item.target_path.version.as_deref(),
      (pos % 5 == 0).then_some("v1")
    );
  }

  // Corrupt SROW payload in outbox rejects cleanly via TriggerErr::Codec.
  let bad_entry = OutboxEntry {
    next_attempt_ms: 1000,
    event_id: 999_999,
    tenant_id: t1.get(),
    ..OutboxEntry::default()
  };
  let bad_key = tenant_row_key(
    t1,
    sys_table_id::OUTBOX,
    bad_entry.key().to_handle().as_slice(),
  );
  let mut wtxn = kv.begin(None).await.unwrap();
  wtxn.put(bad_key, b"SROW\x00".to_vec()).unwrap();
  wtxn
    .commit(&[kv.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();
  // Corrupt SROW payload in outbox does not trip key-only next_due_ms, and is rejected on poll_ready.
  let bad_entry = OutboxEntry {
    next_attempt_ms: 1000,
    event_id: 999_999,
    tenant_id: t1.get(),
    ..OutboxEntry::default()
  };
  let bad_key = tenant_row_key(
    t1,
    sys_table_id::OUTBOX,
    bad_entry.key().to_handle().as_slice(),
  );
  let mut wtxn = kv.begin(None).await.unwrap();
  wtxn.put(bad_key, b"SROW\x00".to_vec()).unwrap();
  wtxn
    .commit(&[kv.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();
  assert_eq!(outbox.next_due_ms().await.unwrap(), Some(1000));
  assert!(matches!(
    outbox.poll_ready(2500, 10).await,
    Err(TriggerErr::Codec(_))
  ));
}

#[hio::test]
async fn rv18_04_outbox_caches_tenants_zero_payload_decode_and_hop_depth_code() {
  struct CountingRejectInvoker {
    attempt_seen: Rc<RefCell<Vec<u32>>>,
  }

  impl WorkerInvoker for CountingRejectInvoker {
    async fn invoke_trigger(&self, _path: &FnPath, event: &TriggerEvent) -> TriggerOutcome {
      self.attempt_seen.borrow_mut().push(event.attempt);
      if event.attempt < 3 {
        TriggerOutcome::Retry {
          code: Box::from("TIMEOUT"),
          msg: Box::from("transient timeout"),
        }
      } else {
        TriggerOutcome::Reject {
          code: Box::from("LOOP_DEPTH_EXCEEDED"),
          msg: Box::from("hop guard tripped"),
        }
      }
    }
  }

  let kv = MemKvStore::new();
  // Seed 1,000 idle tenant rows without any outbox rows.
  let mut batch = Vec::with_capacity(1000);
  let mut fence_li = Vec::new();
  for raw_id in 500..=1_499_u64 {
    let (mut key, _) =
      rel_table_range(true, &raw_id.to_be_bytes(), sys_table_id::TENANT).expect("tenant range");
    key.push(b'r');
    key.extend_from_slice(&raw_id.to_be_bytes());
    if fence_li.is_empty() {
      fence_li.push(kv.shard_fence(&key).expect("fence"));
    }
    batch.push(WriteItem {
      key,
      op: WriteOp::Put(vec![1]),
      cond: WriteCond::None,
    });
  }
  kv.write_batch(&fence_li, &batch, None).await.unwrap();

  let writer_outbox = KvTriggerOutbox::new(kv.clone());
  let t1 = TenantId::new(3_001).unwrap();
  let t2 = TenantId::new(3_002).unwrap();
  let mut txn = kv.begin(None).await.unwrap();

  let mut item1 = sample_item(42_001, "/ops/cert/hop", 3, 10);
  item1.event.origin_tenant_id = t1;
  item1.event.runner_tenant_id = t1;
  item1.tenant_id = t1;
  item1.event.hop_depth = 1;
  item1.next_attempt_ms = 1_000;
  writer_outbox.enqueue_in_txn(&mut txn, &item1).unwrap();

  let mut item2 = sample_item(42_002, "/ops/cert/hop", 3, 10);
  item2.event.origin_tenant_id = t2;
  item2.event.runner_tenant_id = t2;
  item2.tenant_id = t2;
  item2.next_attempt_ms = 2_000;
  writer_outbox.enqueue_in_txn(&mut txn, &item2).unwrap();
  txn
    .commit(&[kv.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();

  // Cold handle discovers active tenants at most once across 10 next_due_ms calls with zero payload decodes.
  let cold_outbox = KvTriggerOutbox::new(kv.clone());
  let before_decoded = cold_outbox.decoded_payload_cnt();
  for _ in 0..10 {
    assert_eq!(cold_outbox.next_due_ms().await.unwrap(), Some(1_000));
  }
  assert_eq!(cold_outbox.full_discovery_cnt(), 1);
  assert_eq!(cold_outbox.decoded_payload_cnt(), before_decoded);

  // Drive item1 to terminal failure on attempt 3 while hop_depth=1, then inspect R03 trigger_error (Table 8).
  let disp = TriggerDispatcher::new(
    cold_outbox,
    CountingRejectInvoker {
      attempt_seen: Rc::new(RefCell::new(Vec::new())),
    },
    RecordingErrorSink {
      fail: Cell::new(false),
      rec_li: Rc::new(RefCell::new(Vec::new())),
    },
  );
  let _ = disp.dispatch_once(1_000, 1).await.unwrap();
  let _ = disp.dispatch_once(1_100, 1).await.unwrap();
  let s3 = disp.dispatch_once(1_500, 1).await.unwrap();
  assert_eq!(s3.terminal_failed, 1);

  let rel = KvRelEngine::new(kv.clone());
  rel.register_static_table(&TRIGGER_ERROR_SCHEMA);
  rel.register_table(schema_to_table_meta(&TRIGGER_ERROR_SCHEMA));
  let rtxn = rel
    .begin(
      t1,
      DatabaseId::new(0),
      SchemaId::new(0),
      sys_table_id::TRIGGER_ERROR,
    )
    .await
    .unwrap();
  let err_row = TriggerErrorRecord::get(
    &rtxn,
    &TriggerErrorRecordKey {
      tenant_id: t1.get(),
      error_id: 42_001,
    },
  )
  .await
  .unwrap()
  .expect("R03 trigger_error row present");
  rtxn.rollback().await.unwrap();

  assert_eq!(
    err_row.hop_depth, 1,
    "hop_depth must reflect event hop_depth, not retry attempt"
  );
  assert_eq!(
    err_row.code, 1001,
    "LOOP_DEPTH_EXCEEDED must map deterministically to 1001"
  );
  assert!(err_row.message.contains("attempt=3"));

  let raw_sys_err = kv
    .scan(&KeyRange::forward(b"sys/err/", b"sys/erz", 10), None, None)
    .await
    .unwrap();
  assert!(
    raw_sys_err.is_empty(),
    "bare sys/err/ keys must never be written"
  );
}

#[hio::test]
async fn rv18_04_poll_ready_discovers_external_tenant_after_empty_cache() {
  let kv = MemKvStore::new();
  let reader = KvTriggerOutbox::new(kv.clone());
  assert!(reader.poll_ready(1_000, 16).await.unwrap().is_empty());
  assert_eq!(reader.next_due_ms().await.unwrap(), None);

  // External handle shares the per-store hub and notifies commit for a brand-new tenant.
  let writer = KvTriggerOutbox::new(kv.clone()).with_hub(reader.hub());
  let t_ext = TenantId::new(7_001).unwrap();
  let mut txn = kv.begin(None).await.unwrap();
  let mut future = sample_item(51_001, "/ops/cert/ext", 2, 10);
  future.event.origin_tenant_id = t_ext;
  future.event.runner_tenant_id = t_ext;
  future.tenant_id = t_ext;
  future.next_attempt_ms = 50_000;
  writer.enqueue_in_txn(&mut txn, &future).unwrap();
  let mut due = sample_item(51_002, "/ops/cert/ext", 2, 10);
  due.event.origin_tenant_id = t_ext;
  due.event.runner_tenant_id = t_ext;
  due.tenant_id = t_ext;
  due.next_attempt_ms = 1_000;
  writer.enqueue_in_txn(&mut txn, &due).unwrap();
  txn
    .commit(&[kv.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();
  writer.notify_tenant_committed(t_ext);

  let ready = reader.poll_ready(1_500, 16).await.unwrap();
  assert_eq!(ready.len(), 1);
  assert_eq!(ready[0].event.event_id, 51_002);

  let disc_after_poll = reader.full_discovery_cnt();
  assert_eq!(reader.next_due_ms().await.unwrap(), Some(1_000));
  assert_eq!(reader.full_discovery_cnt(), disc_after_poll);
}

#[hio::test]
async fn rv28_03_poll_ready_uses_cache_and_discovers_external_tenant_without_full_scan() {
  // 1. Cold start with 1,000 idle tenants + 2 active outbox tenants:
  //    10x poll_ready + 10x next_due_ms executes at most 1 full discovery.
  let kv = MemKvStore::new();
  let mut batch = Vec::with_capacity(1000);
  let mut fence_li = Vec::new();
  for raw_id in 500..=1_499_u64 {
    let (mut key, _) =
      rel_table_range(true, &raw_id.to_be_bytes(), sys_table_id::TENANT).expect("tenant range");
    key.push(b'r');
    key.extend_from_slice(&raw_id.to_be_bytes());
    if fence_li.is_empty() {
      fence_li.push(kv.shard_fence(&key).expect("fence"));
    }
    batch.push(WriteItem {
      key,
      op: WriteOp::Put(vec![1]),
      cond: WriteCond::None,
    });
  }
  kv.write_batch(&fence_li, &batch, None).await.unwrap();

  let writer_seed = KvTriggerOutbox::new(kv.clone());
  let t1 = TenantId::new(4_001).unwrap();
  let t2 = TenantId::new(4_002).unwrap();
  let mut txn = kv.begin(None).await.unwrap();
  for (tid, eid, due_ms) in [(t1, 61_001_u64, 1_000_u64), (t2, 61_002_u64, 1_200_u64)] {
    let mut item = sample_item(eid, "/ops/cert/rv28", 2, 10);
    item.event.origin_tenant_id = tid;
    item.event.runner_tenant_id = tid;
    item.tenant_id = tid;
    item.next_attempt_ms = due_ms;
    writer_seed.enqueue_in_txn(&mut txn, &item).unwrap();
  }
  txn
    .commit(&[kv.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();

  let cold = KvTriggerOutbox::new(kv.clone());
  for _ in 0..10 {
    let ready = cold.poll_ready(2_000, 16).await.unwrap();
    assert_eq!(ready.len(), 2);
    assert_eq!(cold.next_due_ms().await.unwrap(), Some(1_000));
  }
  assert!(
    cold.full_discovery_cnt() <= 1,
    "expected at most 1 full discovery across 10 poll_ready + 10 next_due_ms, got {}",
    cold.full_discovery_cnt()
  );

  // 2. External handle writes brand-new tenant after repeated empty-cache polls:
  //    polls before the write do not bump full_discovery_cnt, and poll_ready sees it immediately.
  let kv2 = MemKvStore::new();
  let reader = KvTriggerOutbox::new(kv2.clone());
  for _ in 0..5 {
    assert!(reader.poll_ready(1_500, 16).await.unwrap().is_empty());
    assert_eq!(reader.next_due_ms().await.unwrap(), None);
  }
  let base_disc = reader.full_discovery_cnt();
  assert_eq!(base_disc, 1);

  let writer = KvTriggerOutbox::new(kv2.clone()).with_hub(reader.hub());
  let t_ext = TenantId::new(7_002).unwrap();
  let mut wtxn = kv2.begin(None).await.unwrap();
  let mut ext_item = sample_item(62_001, "/ops/cert/ext", 2, 10);
  ext_item.event.origin_tenant_id = t_ext;
  ext_item.event.runner_tenant_id = t_ext;
  ext_item.tenant_id = t_ext;
  ext_item.next_attempt_ms = 1_100;
  writer.enqueue_in_txn(&mut wtxn, &ext_item).unwrap();
  wtxn
    .commit(&[kv2.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();
  writer.notify_tenant_committed(t_ext);

  let ready = reader.poll_ready(1_500, 16).await.unwrap();
  assert_eq!(ready.len(), 1);
  assert_eq!(ready[0].event.event_id, 62_001);
  assert_eq!(reader.next_due_ms().await.unwrap(), Some(1_100));
  assert_eq!(reader.full_discovery_cnt(), base_disc);

  // 3. Explicit refresh_tenants discovers a raw-written tenant without enqueue_in_txn.
  let t_raw = TenantId::new(7_003).unwrap();
  let raw_env = OutboxEnvelope {
    origin_tenant_id: t_raw.get(),
    runner_tenant_id: t_raw.get(),
    engine_id: EngineId::SYS.get(),
    source_path: String::from("sys/tenant"),
    event_kind: String::from("create"),
    commit_ts: 100,
    trace_id: 1,
    inline_payload: b"{}".to_vec(),
    locator: Vec::new(),
    target_module: String::from("ops/cert/raw"),
    target_sub_path: String::from("/"),
    target_version: None,
    max_depth: 4,
    max_attempts: 1,
    base_backoff_ms: 100,
    is_alert_rule: false,
  };
  write_raw_outbox_entry(&kv2, t_raw, t_raw.get(), 62_002, &raw_env).await;
  reader.refresh_tenants();
  let refreshed = reader.poll_ready(1_500, 16).await.unwrap();
  assert_eq!(refreshed.len(), 2);
  assert!(refreshed.iter().any(|it| it.event.event_id == 62_002));
  assert_eq!(reader.full_discovery_cnt(), base_disc + 1);
}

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
