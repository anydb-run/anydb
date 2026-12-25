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
