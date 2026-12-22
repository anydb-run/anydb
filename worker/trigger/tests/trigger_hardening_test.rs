use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_kv_mock::spi::MemKvStore;
use anydb_kv_spi::{KvStore, KvTxn};
use anydb_worker_spi::{
  BundleLoader, EngineStats, ErrorRecord, ErrorSink, FnPath, NoopWorkerHost, ScheduledEvent,
  TriggerEvent, TriggerOutcome, TriggerSource, WorkerBundle, WorkerChunk, WorkerChunkKind,
  WorkerEngine, WorkerErr, WorkerHost, WorkerQuota, WorkerReq, WorkerRes, WorkerResult,
};
use anydb_worker_trigger::{
  EngineInvoker, KvTriggerOutbox, OutboxItem, TriggerClock, TriggerDispatcher, TriggerLoop,
  TriggerOutbox, TriggerWake, WorkerInvoker,
};
use hlc_clock::HlcTs;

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
      out.push(
        src_li
          .get(i)
          .cloned()
          .unwrap_or(TriggerOutcome::Ack),
      );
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
      source: TriggerSource::Pg,
      source_path: Box::from("pg/ops/cert/cert"),
      event_kind: Box::from("insert"),
      ts: HlcTs::new(1000, 0),
      attempt: 1,
      payload: b"{}".to_vec(),
    },
    tenant_id: 7,
    target_path: FnPath::parse_single(7, path, None).unwrap(),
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
  let outbox = KvTriggerOutbox::new(kv.clone());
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
    KvTriggerOutbox::new(kv.clone()),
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
  assert_eq!(KvTriggerOutbox::new(kv.clone()).next_due_ms().await.unwrap(), None);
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
      .enqueue_in_txn(
        &mut txn,
        &sample_item(id, &format!("/m/{id}"), 1, 100),
      )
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

  fn evict(&mut self, _tenant_id: u64, _module: &str) -> usize {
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
    Ok(
      event_li
        .iter()
        .map(|_| TriggerOutcome::Ack)
        .collect(),
    )
  }
}

#[hio::test]
async fn engine_invoker_loads_bundle_once_and_batches_events() {
  let seen_li = Rc::new(RefCell::new(Vec::new()));
  let load_cnt = Rc::new(Cell::new(0));
  let bundle = WorkerBundle {
    path: FnPath::parse_single(7, "ops/cert", Some("etag-1")).unwrap(),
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
  let path = FnPath::parse_single(7, "ops/cert", None).unwrap();
  let event_li = vec![
    TriggerEvent {
      event_id: 1,
      source: TriggerSource::Pg,
      source_path: Box::from("t"),
      event_kind: Box::from("insert"),
      ts: HlcTs::new(1, 0),
      attempt: 1,
      payload: Vec::new(),
    },
    TriggerEvent {
      event_id: 2,
      source: TriggerSource::Pg,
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
