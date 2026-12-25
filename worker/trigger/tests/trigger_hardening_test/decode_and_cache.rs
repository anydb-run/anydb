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
