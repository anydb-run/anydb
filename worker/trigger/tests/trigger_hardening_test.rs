use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_worker::NoopWorkerHost;
use anydb_spi_kv::{KeyRange, KvErr, KvPair, KvResult, KvStore, KvTxn, WriteItem, WriteOp};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{EngineId, TableId, TenantId};
use anydb_spi_worker::{
  BundleLoader, EngineStats, ErrorRecord, ErrorSink, FnPath, ScheduledEvent,
  TriggerEvent, TriggerOutcome, WorkerBundle, WorkerChunk, WorkerChunkKind, WorkerEngine,
  WorkerErr, WorkerHost, WorkerQuota, WorkerReq, WorkerRes, WorkerResult,
};
use anydb_worker_trigger::{
  EngineInvoker, KvTriggerOutbox, OutboxItem, SysTriggerOutbox, TriggerClock, TriggerDispatcher,
  TriggerLoop, TriggerOutbox, TriggerWake, WorkerInvoker,
};
use hlc_clock::HlcTs;

fn tenant_main_prefix(tenant_id: TenantId, table_id: TableId) -> Vec<u8> {
  let mut out = Vec::with_capacity(20);
  out.push(b's');
  out.extend_from_slice(&8_u16.to_be_bytes());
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
  if key.len() < 20 || key[0] != b's' || key[19] != b'r' {
    return None;
  }
  if u16::from_be_bytes(key[1..3].try_into().ok()?) != 8 {
    return None;
  }
  let tenant_id = TenantId::new(u64::from_be_bytes(key[3..11].try_into().ok()?))?;
  let table_id = TableId::new(u64::from_be_bytes(key[11..19].try_into().ok()?));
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

fn sample_item(event_id: u64, path: &str, max_retry: u32, base_backoff_ms: u64) -> OutboxItem {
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
    max_retry,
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
  txn.commit(None).await.unwrap();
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
  txn.commit(None).await.unwrap();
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
  assert!(failed.is_err());
  assert_eq!(outbox.next_due_ms().await.unwrap(), Some(1000));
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
  let stats = restarted.dispatch_once(1000, 10).await.unwrap();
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
  txn.commit(None).await.unwrap();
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
  txn.commit(None).await.unwrap();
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

#[derive(Clone)]
struct FailErrorStore {
  inner: MemKvStore,
  fail: Rc<Cell<bool>>,
}

impl KvStore for FailErrorStore {
  type Txn = <MemKvStore as KvStore>::Txn;

  fn epoch(&self) -> anydb_spi_type::Epoch {
    self.inner.epoch()
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<Instant>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<Instant>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<Instant>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn write_batch(&self, item_li: &[WriteItem], deadline: Option<Instant>) -> KvResult<HlcTs> {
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
    self.inner.write_batch(item_li, deadline).await
  }

  async fn delete_range(
    &self,
    start: &[u8],
    end: &[u8],
    deadline: Option<Instant>,
  ) -> KvResult<u64> {
    self.inner.delete_range(start, end, deadline).await
  }

  async fn begin(&self, deadline: Option<Instant>) -> KvResult<Self::Txn> {
    self.inner.begin(deadline).await
  }
}

#[hio::test]
async fn atomic_terminal_error_failure_keeps_pending_and_restart_writes_once() {
  let inner = MemKvStore::new();
  let fail = Rc::new(Cell::new(true));
  let store = FailErrorStore {
    inner: inner.clone(),
    fail: Rc::clone(&fail),
  };
  let outbox = SysTriggerOutbox::new(store.clone());
  let mut txn = store.begin(None).await.unwrap();
  outbox
    .enqueue_in_txn(&mut txn, &sample_item(33, "/ops/cert/dispatch", 1, 100))
    .unwrap();
  txn.commit(None).await.unwrap();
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
  assert_eq!(outbox.next_due_ms().await.unwrap(), Some(1000));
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
    SysTriggerOutbox::new(store.clone()),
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
  let stats = restarted.dispatch_once(1000, 10).await.unwrap();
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
    SysTriggerOutbox::new(store).next_due_ms().await.unwrap(),
    None
  );
  let again = restarted.dispatch_once(1000, 10).await.unwrap();
  assert_eq!(again.polled, 0);
}

#[hio::test]
async fn outbox_key_is_colocated_in_origin_tenant_shard_with_system_table_encoding() {
  let kv = MemKvStore::new();
  let outbox = SysTriggerOutbox::new(kv.clone());
  let tenant = TenantId::new(7).expect("tenant");
  let item = sample_item(41, "/ops/cert/dispatch", 1, 100);
  let mut txn = kv.begin(None).await.unwrap();
  outbox.enqueue_in_txn(&mut txn, &item).unwrap();
  txn.commit(None).await.unwrap();
  let prefix = tenant_main_prefix(tenant, sys_table_id::OUTBOX);
  let end = prefix_upper(&prefix).unwrap();
  let rows = kv
    .scan(&KeyRange::forward(prefix, end, 10), None, None)
    .await
    .unwrap();
  assert_eq!(rows.len(), 1);
  let expected = tenant_row_key(
    tenant,
    sys_table_id::OUTBOX,
    &[
      &item.next_attempt_ms.to_be_bytes()[..],
      &item.event.event_id.to_be_bytes()[..],
    ]
    .concat(),
  );
  assert_eq!(rows[0].key, expected);
  assert_eq!(rows[0].val[0], 1);
  let raw: OutboxEntryProbe = icode::decode(&rows[0].val[1..]).unwrap();
  assert_eq!(raw.origin_tenant_id, 7);
  assert_eq!(raw.runner_tenant_id, 7);
  assert_eq!(raw.target_module, "ops/cert/dispatch");
  assert_eq!(raw.target_sub_path, "/");
}

#[derive(icode::Decode)]
struct OutboxEntryProbe {
  event_id: u64,
  origin_tenant_id: u64,
  runner_tenant_id: u64,
  engine_id: u16,
  source_path: String,
  event_kind: String,
  commit_ts: u64,
  trace_id: u64,
  hop_depth: u8,
  truncated: bool,
  locator: Vec<u8>,
  inline_payload: Vec<u8>,
  next_attempt_ms: u64,
  rule_id: u64,
  target_module: String,
  target_sub_path: String,
  target_version: Option<String>,
  attempt: u32,
  max_retry: u32,
  base_backoff_ms: u64,
  is_alert_rule: bool,
}
