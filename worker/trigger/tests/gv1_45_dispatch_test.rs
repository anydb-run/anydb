use std::{
  cell::{Cell, RefCell},
  future::{pending, poll_fn},
  rc::Rc,
  task::Poll,
  time::{Duration, Instant},
};

use anydb_mock_kv::spi::MemKvStore;
use anydb_rel_sys::{TRIGGER_ERROR_SCHEMA, TriggerErrorRecord, TriggerErrorRecordKey};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_rel::RelStaticTable;
use anydb_spi_tenant::{AncestorPath, EventScope, sys_table_id};
use anydb_spi_type::{DatabaseId, EngineId, SchemaId, TenantId};
use anydb_spi_worker::{
  ErrorRecord, ErrorSink, FnPath, TriggerEvent, TriggerOutcome, WorkerResult,
};
use anydb_store::KvRelEngine;
use anydb_worker_trigger::{
  AbortSource, KvTriggerOutbox, OutboxItem, RuleRouter, StdTriggerClock, StdTriggerWake,
  SysErrorSink, TriggerClock, TriggerDispatcher, TriggerOutbox, TriggerRule, TriggerWake,
  WorkerInvoker, derive_error_id,
};
use hio::time::{sleep, timeout};
use hlc_clock::HlcTs;

#[derive(Clone, Default)]
struct MemorySink {
  err_li: Rc<RefCell<Vec<ErrorRecord>>>,
}

impl ErrorSink for MemorySink {
  async fn record_error(&self, rec: ErrorRecord) -> WorkerResult<()> {
    self.err_li.borrow_mut().push(rec);
    Ok(())
  }
}

fn make_item(
  tenant_id: u64,
  event_id: u64,
  next_attempt_ms: u64,
  module: &str,
  trace_id: u64,
  retry: (u32, u64),
) -> OutboxItem {
  let (max_attempts, base_backoff_ms) = retry;
  let tid = TenantId::new(tenant_id).expect("non-zero tenant");
  OutboxItem {
    event: TriggerEvent {
      event_id,
      source: EngineId::S3,
      origin_tenant_id: tid,
      runner_tenant_id: tid,
      trace_id,
      hop_depth: 0,
      truncated: false,
      locator: None,
      source_path: Box::from("s3/b/k"),
      event_kind: Box::from("put"),
      ts: HlcTs::new(next_attempt_ms, 0),
      attempt: 1,
      payload: vec![b'p'; 32],
    },
    tenant_id: tid,
    target_path: FnPath::parse_single(tid, module, None).expect("path"),
    is_alert_rule: false,
    next_attempt_ms,
    max_attempts,
    base_backoff_ms,
  }
}

async fn enqueue_li(kv: &MemKvStore, outbox: &KvTriggerOutbox<MemKvStore>, item_li: &[OutboxItem]) {
  let mut txn = kv.begin(None).await.expect("begin");
  for item in item_li {
    outbox.enqueue_in_txn(&mut txn, item).expect("enqueue");
  }
  txn
    .commit(&[kv.shard_fence(b"outbox").expect("fence")], None)
    .await
    .expect("commit");
}

#[hio::test]
async fn gv1_45_batch_short_reply_reports_group_batch_count() {
  struct ShortReplyInvoker;

  impl WorkerInvoker for ShortReplyInvoker {
    async fn invoke_trigger(&self, _path: &FnPath, _event: &TriggerEvent) -> TriggerOutcome {
      TriggerOutcome::Ack
    }

    async fn invoke_trigger_batch(
      &self,
      _path: &FnPath,
      _event_li: &[TriggerEvent],
    ) -> Vec<TriggerOutcome> {
      // Return 1 outcome for a 2-event batch to trigger BATCH_SHORT_REPLY on the 2nd item.
      vec![TriggerOutcome::Ack]
    }
  }

  let kv = MemKvStore::new();
  let outbox = KvTriggerOutbox::new(kv.clone()).with_external_error_sink();
  let sink = MemorySink::default();
  enqueue_li(
    &kv,
    &outbox,
    &[
      make_item(1, 1, 1_000, "ops/solo", 10, (1, 100)),
      make_item(1, 2, 1_000, "ops/batch", 20, (1, 100)),
      make_item(1, 3, 1_000, "ops/batch", 20, (1, 100)),
    ],
  )
  .await;

  let dispatcher = TriggerDispatcher::new(outbox.clone(), ShortReplyInvoker, sink.clone());
  let stats = dispatcher.dispatch_once(1_000, 10).await.expect("dispatch");
  assert_eq!(stats.polled, 3);
  assert_eq!(stats.delivered, 2);
  assert_eq!(stats.terminal_failed, 1);

  let err_li = sink.err_li.borrow();
  assert_eq!(err_li.len(), 1);
  assert_eq!(err_li[0].err_code.as_ref(), "BATCH_SHORT_REPLY");
  assert_eq!(
    err_li[0].err_msg.as_ref(),
    "invoker returned 1 outcomes for 2 events"
  );
}

#[hio::test]
async fn gv1_45_timeout_and_cooperative_cancel_release_claims() {
  struct HangOrAckInvoker {
    hang: bool,
  }

  impl WorkerInvoker for HangOrAckInvoker {
    async fn invoke_trigger(&self, _path: &FnPath, _event: &TriggerEvent) -> TriggerOutcome {
      if self.hang {
        pending::<TriggerOutcome>().await
      } else {
        TriggerOutcome::Ack
      }
    }
  }

  // 1. Timeout enforces lease_ms and reschedules item for retry.
  let kv = MemKvStore::new();
  let outbox = KvTriggerOutbox::new(kv.clone());
  let sink = MemorySink::default();
  enqueue_li(
    &kv,
    &outbox,
    &[make_item(2, 11, 500, "ops/hang", 1, (2, 100))],
  )
  .await;

  let dispatcher =
    TriggerDispatcher::new(outbox.clone(), HangOrAckInvoker { hang: true }, sink).with_lease_ms(30);
  let start = Instant::now();
  let stats = dispatcher
    .dispatch_once_with_timeout(500, 4, None, sleep)
    .await
    .expect("timeout dispatch");
  assert!(start.elapsed() < Duration::from_millis(500));
  assert_eq!(stats.polled, 1);
  assert_eq!(stats.retried, 1);
  assert_eq!(outbox.next_due_ms().await.expect("due"), Some(600));

  // 2. Cooperative cancel wakes immediately and restores claims without bumping attempt.
  struct GateState {
    entered: Cell<usize>,
  }

  struct GateInvoker {
    gate: Rc<GateState>,
  }

  impl WorkerInvoker for GateInvoker {
    async fn invoke_trigger(&self, _path: &FnPath, _event: &TriggerEvent) -> TriggerOutcome {
      self.gate.entered.set(self.gate.entered.get() + 1);
      poll_fn(|_| Poll::Pending).await
    }
  }

  let kv2 = MemKvStore::new();
  let outbox2 = KvTriggerOutbox::new(kv2.clone());
  enqueue_li(
    &kv2,
    &outbox2,
    &[
      make_item(3, 21, 1_000, "ops/a", 1, (2, 50)),
      make_item(3, 22, 1_000, "ops/b", 2, (2, 50)),
    ],
  )
  .await;

  let gate = Rc::new(GateState {
    entered: Cell::new(0),
  });
  let cancel_src = AbortSource::new();
  let cancel = cancel_src.token();
  let cancel_bg = cancel_src;
  let gate_bg = Rc::clone(&gate);
  let trigger_task = hio::spawn_local(async move {
    while gate_bg.entered.get() == 0 {
      sleep(Duration::from_millis(1)).await;
    }
    cancel_bg.abort();
  });

  let cancel_disp =
    TriggerDispatcher::new(outbox2.clone(), GateInvoker { gate }, MemorySink::default())
      .with_max_concurrency(1);
  let cancel_stats = cancel_disp
    .dispatch_once_cancelable(1_000, 8, &cancel)
    .await
    .expect("cancel dispatch");
  let _ = trigger_task.await;
  assert!(cancel.is_aborted());
  assert_eq!(cancel_stats.polled, 2);
  assert_eq!(cancel_stats.cancelled, 2);
  assert_eq!(cancel_stats.delivered, 0);

  // Follow-up pass delivers the restored claims cleanly.
  let recover_disp = TriggerDispatcher::new(
    outbox2,
    HangOrAckInvoker { hang: false },
    MemorySink::default(),
  );
  let rec_stats = recover_disp
    .dispatch_once(1_000, 8)
    .await
    .expect("recover dispatch");
  assert_eq!(rec_stats.delivered, 2);
}

#[hio::test]
async fn gv1_45_bounded_concurrency_and_group_batch_cap() {
  struct ProbeInvoker {
    inflight: Cell<usize>,
    peak_inflight: Cell<usize>,
    max_batch: Cell<usize>,
  }

  impl WorkerInvoker for ProbeInvoker {
    async fn invoke_trigger(&self, _path: &FnPath, _event: &TriggerEvent) -> TriggerOutcome {
      let cur = self.inflight.get() + 1;
      self.inflight.set(cur);
      self.peak_inflight.set(self.peak_inflight.get().max(cur));
      sleep(Duration::from_millis(15)).await;
      self.inflight.set(self.inflight.get() - 1);
      TriggerOutcome::Ack
    }

    async fn invoke_trigger_batch(
      &self,
      _path: &FnPath,
      event_li: &[TriggerEvent],
    ) -> Vec<TriggerOutcome> {
      self.max_batch.set(self.max_batch.get().max(event_li.len()));
      let cur = self.inflight.get() + 1;
      self.inflight.set(cur);
      self.peak_inflight.set(self.peak_inflight.get().max(cur));
      sleep(Duration::from_millis(15)).await;
      self.inflight.set(self.inflight.get() - 1);
      vec![TriggerOutcome::Ack; event_li.len()]
    }
  }

  let kv = MemKvStore::new();
  let outbox = KvTriggerOutbox::new(kv.clone());
  let items = vec![
    make_item(4, 1, 100, "ops/g0", 1, (2, 50)),
    make_item(4, 2, 100, "ops/g1", 2, (2, 50)),
    make_item(4, 3, 100, "ops/g2", 3, (2, 50)),
    make_item(4, 4, 100, "ops/batch", 9, (2, 50)),
    make_item(4, 5, 100, "ops/batch", 9, (2, 50)),
    make_item(4, 6, 100, "ops/batch", 9, (2, 50)),
    make_item(4, 7, 100, "ops/batch", 9, (2, 50)),
    make_item(4, 8, 100, "ops/batch", 9, (2, 50)),
  ];
  enqueue_li(&kv, &outbox, &items).await;

  let invoker = Rc::new(ProbeInvoker {
    inflight: Cell::new(0),
    peak_inflight: Cell::new(0),
    max_batch: Cell::new(0),
  });
  let invoker_ref = Rc::clone(&invoker);
  struct SharedInvoker(Rc<ProbeInvoker>);
  impl WorkerInvoker for SharedInvoker {
    async fn invoke_trigger(&self, path: &FnPath, event: &TriggerEvent) -> TriggerOutcome {
      self.0.invoke_trigger(path, event).await
    }
    async fn invoke_trigger_batch(
      &self,
      path: &FnPath,
      event_li: &[TriggerEvent],
    ) -> Vec<TriggerOutcome> {
      self.0.invoke_trigger_batch(path, event_li).await
    }
  }

  let disp = TriggerDispatcher::new(outbox, SharedInvoker(invoker), MemorySink::default())
    .with_max_concurrency(2)
    .with_max_group_batch(2);
  let stats = disp.dispatch_once(100, 16).await.expect("dispatch");
  assert_eq!(stats.delivered, 8);
  assert_eq!(stats.batch_call_cnt, 2);
  assert!(invoker_ref.peak_inflight.get() <= 2);
  assert_eq!(invoker_ref.peak_inflight.get(), 2);
  assert_eq!(invoker_ref.max_batch.get(), 2);
}

#[hio::test]
async fn gv1_45_jittered_backoff_stays_within_bounds_and_unknown_err_code_is_1999() {
  struct AlwaysRetryInvoker;
  impl WorkerInvoker for AlwaysRetryInvoker {
    async fn invoke_trigger(&self, _path: &FnPath, _event: &TriggerEvent) -> TriggerOutcome {
      TriggerOutcome::Retry {
        code: Box::from("SOME_CUSTOM_RETRY"),
        msg: Box::from("try again"),
      }
    }
  }

  let kv = MemKvStore::new();
  let outbox = KvTriggerOutbox::new(kv.clone());
  enqueue_li(
    &kv,
    &outbox,
    &[make_item(5, 31, 10_000, "ops/retry", 1, (2, 1_000))],
  )
  .await;

  let disp = TriggerDispatcher::new(outbox.clone(), AlwaysRetryInvoker, MemorySink::default())
    .with_backoff_jitter_bps(2_500);
  let stats = disp.dispatch_once(10_000, 4).await.expect("retry pass");
  assert_eq!(stats.retried, 1);
  let due = outbox.next_due_ms().await.expect("due").expect("some due");
  assert!(
    (10_750..=11_250).contains(&due),
    "unexpected jitter due={due}"
  );

  // Exhaust retry and verify SysErrorSink records ERR_CODE_UNKNOWN (1999).
  let sink = SysErrorSink::new(kv.clone());
  let rec = ErrorRecord {
    event_id: 99,
    tenant_id: TenantId::new(5).expect("tenant"),
    target_path: Box::from("/ops/custom"),
    err_code: Box::from("UNMAPPED_PLUGIN_CODE"),
    err_msg: Box::from("custom fault"),
    ts: HlcTs::new(12_000, 0),
    attempt: 1,
  };
  let expected_error_id = derive_error_id(&rec, 0, 0);
  sink.record_error(rec).await.expect("record");

  let rel = KvRelEngine::new(kv);
  rel.register_static_table(&TRIGGER_ERROR_SCHEMA);
  rel.register_table(TRIGGER_ERROR_SCHEMA.to_table_meta());
  let txn = rel
    .begin(
      TenantId::new(5).expect("tenant"),
      DatabaseId::new(0),
      SchemaId::new(0),
      sys_table_id::TRIGGER_ERROR,
    )
    .await
    .expect("begin rel");
  let row = TriggerErrorRecord::get(
    &txn,
    &TriggerErrorRecordKey {
      tenant_id: 5,
      error_id: expected_error_id,
    },
  )
  .await
  .expect("get")
  .expect("row");
  assert_eq!(row.code, 1999);
  assert!(StdTriggerClock.now_ms() > 0);
}

#[test]
fn gv1_45_indexed_rule_router_preserves_order_and_scope() {
  let root = TenantId::ROOT;
  let child = TenantId::new(2).expect("child");
  let other = TenantId::new(9).expect("other");
  let mut router = RuleRouter::new();

  for t in 20..50_u64 {
    let tid = TenantId::new(t).expect("tid");
    router
      .add_rule(TriggerRule {
        rule_id: t * 10,
        tenant_id: t,
        scope: EventScope::SelfOnly,
        source_pattern: Box::from("pg/db/tbl#insert"),
        target_path: FnPath::parse_single(tid, "ops/noise", None).expect("path"),
        is_alert_rule: false,
        max_attempts: 3,
        base_backoff_ms: 100,
      })
      .expect("add noise");
  }

  let rules = [
    TriggerRule {
      rule_id: 1,
      tenant_id: root.get(),
      scope: EventScope::Subtree,
      source_pattern: Box::from("sys/*"),
      target_path: FnPath::parse_single(root, "ops/root_sys", None).expect("path"),
      is_alert_rule: false,
      max_attempts: 3,
      base_backoff_ms: 100,
    },
    TriggerRule {
      rule_id: 2,
      tenant_id: child.get(),
      scope: EventScope::SelfOnly,
      source_pattern: Box::from("sys/audit#write"),
      target_path: FnPath::parse_single(child, "ops/child_exact", None).expect("path"),
      is_alert_rule: false,
      max_attempts: 3,
      base_backoff_ms: 100,
    },
    TriggerRule {
      rule_id: 3,
      tenant_id: child.get(),
      scope: EventScope::SelfOnly,
      source_pattern: Box::from("sys*"),
      target_path: FnPath::parse_single(child, "ops/child_head_wild", None).expect("path"),
      is_alert_rule: false,
      max_attempts: 3,
      base_backoff_ms: 100,
    },
  ];
  for rule in rules {
    router.add_rule(rule).expect("add rule");
  }

  let child_path = AncestorPath::from_slice(&[root, child]).expect("path");
  let sys_ids: Vec<u64> = router
    .match_event_path(&child_path, true, "sys/audit", "write")
    .into_iter()
    .map(|r| r.rule_id)
    .collect();
  assert_eq!(sys_ids, vec![1, 2, 3]);

  let non_sys_ids: Vec<u64> = router
    .match_event_path(&child_path, false, "sys/audit", "write")
    .into_iter()
    .map(|r| r.rule_id)
    .collect();
  assert_eq!(non_sys_ids, vec![2, 3]);

  let direct_ids: Vec<u64> = router
    .match_event(child.get(), "sys_custom", "put")
    .into_iter()
    .map(|r| r.rule_id)
    .collect();
  assert_eq!(direct_ids, vec![3]);

  assert!(
    router
      .match_event(other.get(), "pg/db/tbl", "insert")
      .is_empty()
  );
}

#[test]
fn gv1_45_deep_prefix_trie_handles_same_tenant_root_prefix_fanout() {
  let tid = TenantId::new(42).expect("tenant");
  let mut router = RuleRouter::new();
  for idx in 1..=32_u64 {
    router
      .add_rule(TriggerRule {
        rule_id: idx,
        tenant_id: tid.get(),
        scope: EventScope::SelfOnly,
        source_pattern: format!("pg/db_{idx}/*#insert").into_boxed_str(),
        target_path: FnPath::parse_single(tid, "ops/fanout", None).expect("path"),
        is_alert_rule: false,
        max_attempts: 3,
        base_backoff_ms: 100,
      })
      .expect("add prefix rule");
  }
  router
    .add_rule(TriggerRule {
      rule_id: 99,
      tenant_id: tid.get(),
      scope: EventScope::SelfOnly,
      source_pattern: Box::from("pg/db_7/orders#insert"),
      target_path: FnPath::parse_single(tid, "ops/exact", None).expect("path"),
      is_alert_rule: false,
      max_attempts: 3,
      base_backoff_ms: 100,
    })
    .expect("add exact rule");

  let matched: Vec<u64> = router
    .match_event(tid.get(), "pg/db_7/orders", "insert")
    .into_iter()
    .map(|r| r.rule_id)
    .collect();
  assert_eq!(matched, vec![7, 99]);

  // Adding another rule after querying invalidates the cached PrefixIndex snapshot.
  router
    .add_rule(TriggerRule {
      rule_id: 100,
      tenant_id: tid.get(),
      scope: EventScope::SelfOnly,
      source_pattern: Box::from("pg/db_7/*"),
      target_path: FnPath::parse_single(tid, "ops/catchall", None).expect("path"),
      is_alert_rule: false,
      max_attempts: 3,
      base_backoff_ms: 100,
    })
    .expect("add late rule");
  let matched_after: Vec<u64> = router
    .match_event(tid.get(), "pg/db_7/orders", "insert")
    .into_iter()
    .map(|r| r.rule_id)
    .collect();
  assert_eq!(matched_after, vec![7, 99, 100]);
}

#[hio::test]
async fn gv1_45_std_trigger_wake_waits_for_due_and_parks_without_schedule() {
  let wake = StdTriggerWake;
  let now = wake.now_ms();
  let due = now.saturating_add(25);
  let started = Instant::now();
  wake.wait(Some(due), now).await;
  assert!(started.elapsed() >= Duration::from_millis(10));
  assert!(wake.now_ms() > now);

  let immediate = Instant::now();
  let past = wake.now_ms().saturating_sub(1);
  wake.wait(Some(past), wake.now_ms()).await;
  assert!(immediate.elapsed() < Duration::from_millis(50));

  let parked = timeout(Duration::from_millis(10), wake.wait(None, wake.now_ms())).await;
  assert!(parked.is_err());
}
