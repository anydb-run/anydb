use std::{
  cell::{Cell, RefCell},
  future::poll_fn,
  pin::pin,
  rc::Rc,
  task::{Context, Poll, Waker},
  time::{Duration, Instant},
};

use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_worker::NoopWorkerHost;
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_type::{EngineId, TenantId};
use anydb_spi_worker::{
  EngineStats, FnPath, ScheduledEvent, TriggerEvent, TriggerOutcome, WorkerBundle, WorkerChunk,
  WorkerChunkKind, WorkerEngine, WorkerHost, WorkerQuota, WorkerReq, WorkerRes, WorkerResult,
};
use anydb_worker_trigger::{
  EngineInvoker, KvTriggerOutbox, TriggerDispatcher, TriggerErr, TriggerLoop, TriggerOutbox,
  WorkerInvoker,
};
use hlc_clock::HlcTs;

use super::common::{
  CountingInvoker, MockEngine, MockLoader, RecordingErrorSink, WakeClock, sample_item,
};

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
  assert!(matches!(next, Some(ref stats) if stats.delivered == 1));
  assert_eq!(call_cnt.get(), 1);
  assert_eq!(wake.wait_due_li.borrow().as_slice(), &[None, Some(5000)]);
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
    valkey_binding_li: Vec::new(),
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

#[hio::test]
async fn engine_invoker_cancellation_propagates_and_restores_engine() {
  struct CancelTrackGuard {
    dropped_cnt: Rc<Cell<usize>>,
    armed: bool,
  }

  impl Drop for CancelTrackGuard {
    fn drop(&mut self) {
      if self.armed {
        self.dropped_cnt.set(self.dropped_cnt.get() + 1);
      }
    }
  }

  struct BlockingCancelEngine {
    block_next: Rc<Cell<bool>>,
    dropped_cnt: Rc<Cell<usize>>,
    completed_cnt: Rc<Cell<usize>>,
  }

  impl WorkerEngine for BlockingCancelEngine {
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
      let mut guard = CancelTrackGuard {
        dropped_cnt: Rc::clone(&self.dropped_cnt),
        armed: true,
      };
      if self.block_next.replace(false) {
        poll_fn(|_| Poll::<()>::Pending).await;
      }
      guard.armed = false;
      self.completed_cnt.set(self.completed_cnt.get() + 1);
      Ok(event_li.iter().map(|_| TriggerOutcome::Ack).collect())
    }
  }

  let tenant = TenantId::new(7).unwrap();
  let bundle = WorkerBundle {
    path: FnPath::parse_single(tenant, "ops/cert", Some("etag-1")).unwrap(),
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
    valkey_binding_li: Vec::new(),
    env_var_li: Vec::new(),
    quota: WorkerQuota::default(),
  };
  let block_next = Rc::new(Cell::new(true));
  let dropped_cnt = Rc::new(Cell::new(0));
  let completed_cnt = Rc::new(Cell::new(0));
  let load_cnt = Rc::new(Cell::new(0));
  let invoker = EngineInvoker::new(
    BlockingCancelEngine {
      block_next: Rc::clone(&block_next),
      dropped_cnt: Rc::clone(&dropped_cnt),
      completed_cnt: Rc::clone(&completed_cnt),
    },
    NoopWorkerHost,
    MockLoader {
      bundle,
      load_cnt: Rc::clone(&load_cnt),
    },
  );
  let path = FnPath::parse_single(tenant, "ops/cert", None).unwrap();
  let event_li = vec![TriggerEvent {
    event_id: 1,
    source: EngineId::PG,
    origin_tenant_id: tenant,
    runner_tenant_id: tenant,
    trace_id: 1,
    hop_depth: 0,
    truncated: false,
    locator: None,
    source_path: Box::from("t"),
    event_kind: Box::from("insert"),
    ts: HlcTs::new(1, 0),
    attempt: 1,
    payload: Vec::new(),
  }];

  {
    let mut fut = pin!(invoker.invoke_trigger_batch(&path, &event_li));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
  }
  assert_eq!(dropped_cnt.get(), 1);
  assert_eq!(completed_cnt.get(), 0);

  let outcome_li = invoker.invoke_trigger_batch(&path, &event_li).await;
  assert_eq!(outcome_li, vec![TriggerOutcome::Ack]);
  assert_eq!(dropped_cnt.get(), 1);
  assert_eq!(completed_cnt.get(), 1);
}
