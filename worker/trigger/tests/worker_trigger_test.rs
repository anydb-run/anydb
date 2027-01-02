use std::{cell::RefCell, mem::size_of, rc::Rc};

use anydb_mock_kv::spi::MemKvStore;
use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use anydb_spi_tenant::{AncestorPath, EventScope, sys_table_id};
use anydb_spi_type::{EngineId, TableId, TenantId};
use anydb_spi_worker::{ErrorRecord, ErrorSink, FnPath, TriggerEvent, TriggerOutcome};
use anydb_worker_trigger::{
  KvTriggerOutbox, OutboxItem, RuleRouter, SysErrorSink, TriggerDispatcher, TriggerErr,
  TriggerOutbox, TriggerRule, WorkerInvoker,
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

fn prefix_upper(prefix: &[u8]) -> Option<Vec<u8>> {
  let pos = prefix.iter().rposition(|&byte| byte < u8::MAX)?;
  let mut upper = prefix[..=pos].to_vec();
  upper[pos] += 1;
  Some(upper)
}

type SeenEventLi = Rc<RefCell<Vec<(String, Vec<u64>)>>>;

#[derive(Clone)]
struct MockInvoker {
  outcome: TriggerOutcome,
  seen: SeenEventLi,
}

impl WorkerInvoker for MockInvoker {
  async fn invoke_trigger(&self, path: &FnPath, event: &TriggerEvent) -> TriggerOutcome {
    self
      .seen
      .borrow_mut()
      .push((path.module.as_ref().to_owned(), vec![event.event_id]));
    self.outcome.clone()
  }

  async fn invoke_trigger_batch(
    &self,
    path: &FnPath,
    event_li: &[TriggerEvent],
  ) -> Vec<TriggerOutcome> {
    let ids: Vec<u64> = event_li.iter().map(|e| e.event_id).collect();
    self
      .seen
      .borrow_mut()
      .push((path.module.as_ref().to_owned(), ids));
    vec![self.outcome.clone(); event_li.len()]
  }
}

fn sample_item(event_id: u64, is_alert_rule: bool, max_attempts: u32) -> OutboxItem {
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
      ts: HlcTs::new(1000, 1),
      attempt: 1,
      payload: b"{\"domain\":\"a.example\"}".to_vec(),
    },
    tenant_id: TenantId::new(7).expect("tenant"),
    target_path: FnPath::parse_bundle(
      TenantId::new(7).unwrap(),
      "ops/cert",
      "/ops/cert/dispatch",
      None,
    )
    .unwrap(),
    is_alert_rule,
    next_attempt_ms: 1000,
    max_attempts,
    base_backoff_ms: 100,
  }
}

const _: () = assert!(size_of::<TriggerErr>() <= 96);

#[hio::test]
async fn in_process_trigger_micro_batch_backoff_and_alert_loop_guard() {
  // Rule matching: exact PG table & wildcard object prefix.
  let mut router = RuleRouter::new();
  router
    .add_rule(TriggerRule {
      rule_id: 1,
      tenant_id: 7,
      scope: EventScope::SelfOnly,
      source_pattern: Box::from("pg/ops/cert/cert#insert"),
      target_path: FnPath::parse_single(TenantId::new(7).unwrap(), "/ops/cert/dispatch", None)
        .unwrap(),
      is_alert_rule: false,
      max_attempts: 3,
      base_backoff_ms: 100,
    })
    .unwrap();
  router
    .add_rule(TriggerRule {
      rule_id: 2,
      tenant_id: 7,
      scope: EventScope::SelfOnly,
      source_pattern: Box::from("obj/certs/prod/*#put"),
      target_path: FnPath::parse_single(TenantId::new(7).unwrap(), "/ops/cert/sync", None).unwrap(),
      is_alert_rule: false,
      max_attempts: 2,
      base_backoff_ms: 50,
    })
    .unwrap();
  assert_eq!(router.match_event(7, "pg/ops/cert/cert", "INSERT").len(), 1);
  assert_eq!(router.match_event(7, "pg/ops/cert/cert", "DELETE").len(), 0);
  assert_eq!(
    router.match_event(7, "obj/certs/prod/a.pem", "put").len(),
    1
  );
  assert_eq!(router.match_event(8, "pg/ops/cert/cert", "INSERT").len(), 0);

  let kv = MemKvStore::new();
  let outbox = KvTriggerOutbox::new(kv.clone());

  // Rolled-back transaction must leak ZERO outbox items.
  let mut tx_abort = kv.begin(None).await.unwrap();
  outbox
    .enqueue_in_txn(&mut tx_abort, &sample_item(1, false, 2))
    .unwrap();
  tx_abort.rollback().await.unwrap();
  assert!(outbox.poll_ready(5000, 10).await.unwrap().is_empty());

  // Two committed events to the same target coalesce into a single micro-batch call.
  let mut tx_ok = kv.begin(None).await.unwrap();
  outbox
    .enqueue_in_txn(&mut tx_ok, &sample_item(2, false, 2))
    .unwrap();
  outbox
    .enqueue_in_txn(&mut tx_ok, &sample_item(20, false, 2))
    .unwrap();
  tx_ok
    .commit(&[kv.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();
  outbox.notify_tenant_committed(TenantId::new(7).unwrap());

  let seen = Rc::new(RefCell::new(Vec::new()));
  let disp_ok = TriggerDispatcher::new(
    outbox.clone(),
    MockInvoker {
      outcome: TriggerOutcome::Ack,
      seen: Rc::clone(&seen),
    },
    SysErrorSink::new(kv.clone()),
  );
  let stats = disp_ok.dispatch_once(1000, 10).await.unwrap();
  assert_eq!(stats.delivered, 2);
  assert_eq!(stats.batch_call_cnt, 1);
  assert_eq!(seen.borrow().len(), 1);
  assert_eq!(seen.borrow()[0].1, vec![2, 20]);

  // Retryable outcome retries with exponential backoff until max_attempts=2, then emits ErrorRecord.
  let mut tx_retry = kv.begin(None).await.unwrap();
  outbox
    .enqueue_in_txn(&mut tx_retry, &sample_item(3, false, 2))
    .unwrap();
  tx_retry
    .commit(&[kv.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();

  let disp_retry = TriggerDispatcher::new(
    outbox.clone(),
    MockInvoker {
      outcome: TriggerOutcome::Retry {
        code: Box::from("TEMP_ERR"),
        msg: Box::from("busy"),
      },
      seen: Rc::clone(&seen),
    },
    SysErrorSink::new(kv.clone()),
  );
  let r1 = disp_retry.dispatch_once(1000, 10).await.unwrap();
  assert_eq!(r1.retried, 1);
  assert_eq!(r1.terminal_failed, 0);
  assert_eq!(disp_retry.dispatch_once(1050, 10).await.unwrap().polled, 0);
  let r2 = disp_retry.dispatch_once(1100, 10).await.unwrap();
  assert_eq!(r2.terminal_failed, 1);

  let err_prefix = tenant_main_prefix(TenantId::new(7).unwrap(), sys_table_id::TRIGGER_ERROR);
  let err_end = prefix_upper(&err_prefix).unwrap();
  let err_rows = kv
    .scan(
      &KeyRange::forward(err_prefix.clone(), err_end.clone(), 10),
      None,
      None,
    )
    .await
    .unwrap();
  assert_eq!(err_rows.len(), 1);
  assert!(String::from_utf8_lossy(&err_rows[0].val).contains("TEMP_ERR"));

  // Permanent Reject records error immediately without backoff.
  let mut tx_rej = kv.begin(None).await.unwrap();
  outbox
    .enqueue_in_txn(&mut tx_rej, &sample_item(5, false, 5))
    .unwrap();
  tx_rej
    .commit(&[kv.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();
  let disp_rej = TriggerDispatcher::new(
    outbox.clone(),
    MockInvoker {
      outcome: TriggerOutcome::Reject {
        code: Box::from("BAD_EVENT"),
        msg: Box::from("invalid payload"),
      },
      seen: Rc::clone(&seen),
    },
    SysErrorSink::new(kv.clone()),
  );
  let rr = disp_rej.dispatch_once(1150, 10).await.unwrap();
  assert_eq!(rr.terminal_failed, 1);
  assert_eq!(rr.retried, 0);

  // Failing alert rule suppresses ErrorSink recursion.
  let mut tx_alert = kv.begin(None).await.unwrap();
  outbox
    .enqueue_in_txn(&mut tx_alert, &sample_item(4, true, 1))
    .unwrap();
  tx_alert
    .commit(&[kv.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();
  let ra = disp_retry.dispatch_once(1200, 10).await.unwrap();
  assert_eq!(ra.terminal_failed, 1);
  assert_eq!(ra.alert_loop_suppressed, 1);
  let err_rows_after = kv
    .scan(&KeyRange::forward(err_prefix, err_end, 10), None, None)
    .await
    .unwrap();
  assert_eq!(err_rows_after.len(), 2);
}

#[test]
fn if30_rule_router_matches_ancestor_subtree() {
  let root = TenantId::new(10).unwrap();
  let child = TenantId::new(11).unwrap();
  let grand = TenantId::new(12).unwrap();
  let outsider = TenantId::new(99).unwrap();

  let mut router = RuleRouter::new();
  // Subtree rule on root targeting sys/tenant#create must reject non-sys source patterns.
  let err = router
    .add_rule(TriggerRule {
      rule_id: 1,
      tenant_id: root.get(),
      scope: EventScope::Subtree,
      source_pattern: Box::from("pg/ops/cert#insert"),
      target_path: FnPath::parse_single(root, "/ops/cert/watch", None).unwrap(),
      is_alert_rule: false,
      max_attempts: 1,
      base_backoff_ms: 10,
    })
    .unwrap_err();
  assert!(
    matches!(err, TriggerErr::InvalidRule(ref msg) if msg.contains("sys/")),
    "expected subtree sys/ validation error, got {err:?}"
  );

  router
    .add_rule(TriggerRule {
      rule_id: 2,
      tenant_id: root.get(),
      scope: EventScope::Subtree,
      source_pattern: Box::from("sys/tenant#*"),
      target_path: FnPath::parse_single(root, "/ops/tenant/watch", None).unwrap(),
      is_alert_rule: false,
      max_attempts: 1,
      base_backoff_ms: 10,
    })
    .unwrap();
  router
    .add_rule(TriggerRule {
      rule_id: 3,
      tenant_id: root.get(),
      scope: EventScope::SelfOnly,
      source_pattern: Box::from("sys/tenant#create"),
      target_path: FnPath::parse_single(root, "/ops/tenant/self", None).unwrap(),
      is_alert_rule: false,
      max_attempts: 1,
      base_backoff_ms: 10,
    })
    .unwrap();

  let grand_path = AncestorPath::from_slice(&[TenantId::ROOT, root, child, grand]).unwrap();
  let matched = router.match_event_path(&grand_path, true, "sys/tenant", "create");
  assert_eq!(
    matched.iter().map(|r| r.rule_id).collect::<Vec<_>>(),
    vec![2]
  );

  // Non-system events never trigger Subtree rules even under an ancestor path.
  assert!(
    router
      .match_event_path(&grand_path, false, "sys/tenant", "create")
      .is_empty()
  );

  // Unrelated branch does not match root's Subtree rule.
  let outsider_path = AncestorPath::from_slice(&[TenantId::ROOT, outsider]).unwrap();
  assert!(
    router
      .match_event_path(&outsider_path, true, "sys/tenant", "create")
      .is_empty()
  );
}

#[hio::test]
async fn if64_exact_backoff_250ms_and_single_attempt_no_reschedule() {
  let kv = MemKvStore::new();
  let outbox = KvTriggerOutbox::new(kv.clone());
  let tenant = TenantId::new(7).unwrap();

  let mut item2 = sample_item(701, false, 2);
  item2.base_backoff_ms = 250;
  item2.next_attempt_ms = 1000;

  let mut item1 = sample_item(702, false, 1);
  item1.base_backoff_ms = 250;
  item1.next_attempt_ms = 2000;

  let mut txn = kv.begin(None).await.unwrap();
  outbox.enqueue_in_txn(&mut txn, &item2).unwrap();
  outbox.enqueue_in_txn(&mut txn, &item1).unwrap();
  txn
    .commit(&[kv.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();

  let seen = Rc::new(RefCell::new(Vec::new()));
  let disp = TriggerDispatcher::new(
    outbox.clone(),
    MockInvoker {
      outcome: TriggerOutcome::Retry {
        code: Box::from("TEMP"),
        msg: Box::from("retry"),
      },
      seen: Rc::clone(&seen),
    },
    SysErrorSink::new(kv.clone()),
  );

  // First attempt of item2 at t=1000 reschedules to t=1250.
  let s1 = disp.dispatch_once(1000, 10).await.unwrap();
  assert_eq!(s1.retried, 1);
  assert_eq!(s1.terminal_failed, 0);

  // At t=1249 (249ms later), item2 must NOT be deliverable.
  assert_eq!(disp.dispatch_once(1249, 10).await.unwrap().polled, 0);

  // At t=1250 (250ms later), item2 delivers its 2nd attempt and transitions to terminal with 1 error row.
  let s2 = disp.dispatch_once(1250, 10).await.unwrap();
  assert_eq!(s2.polled, 1);
  assert_eq!(s2.terminal_failed, 1);
  assert_eq!(s2.retried, 0);

  // Single-attempt item1 at t=2000 fails terminally on first attempt without rescheduling.
  let s3 = disp.dispatch_once(2000, 10).await.unwrap();
  assert_eq!(s3.polled, 1);
  assert_eq!(s3.retried, 0);
  assert_eq!(s3.terminal_failed, 1);
  assert_eq!(outbox.next_due_ms().await.unwrap(), None);

  let err_prefix = tenant_main_prefix(tenant, sys_table_id::TRIGGER_ERROR);
  let err_end = prefix_upper(&err_prefix).unwrap();
  let err_rows = kv
    .scan(&KeyRange::forward(err_prefix, err_end, 10), None, None)
    .await
    .unwrap();
  assert_eq!(err_rows.len(), 2);

  // Rule validation rejects empty normalized target_path.
  let invalid_rule = TriggerRule {
    rule_id: 99,
    tenant_id: 7,
    scope: EventScope::SelfOnly,
    source_pattern: Box::from("pg/ops/cert#insert"),
    target_path: FnPath {
      tenant_id: tenant,
      module: Box::from("///"),
      sub_path: Box::from("/"),
      version: None,
    },
    is_alert_rule: false,
    max_attempts: 1,
    base_backoff_ms: 10,
  };
  assert!(matches!(
    invalid_rule.validate(),
    Err(TriggerErr::InvalidRule(_))
  ));
}

#[hio::test]
async fn fd1_17_claim_cancel_reopen_completes_once_without_duplicating_error() {
  let kv = MemKvStore::new();
  let tenant = TenantId::new(7).expect("tenant");
  let outbox = KvTriggerOutbox::new(kv.clone());

  let mut tx = kv.begin(None).await.unwrap();
  outbox
    .enqueue_in_txn(&mut tx, &sample_item(91, false, 1))
    .unwrap();
  tx.commit(&[kv.shard_fence(b"outbox").unwrap()], None)
    .await
    .unwrap();
  outbox.notify_tenant_committed(tenant);

  // Claim with a short 100ms lease and drop without ack/complete (simulates cancel before finish).
  let ready = outbox.poll_ready(1000, 10).await.unwrap();
  assert_eq!(ready.len(), 1);
  let claimed = outbox.claim(&ready[0], 1000, 100).await.unwrap();
  assert!(claimed.is_some());
  drop(outbox);

  // Reopened outbox/dispatcher must not steal the active lease before expiry (t=1050),
  // and after expiry (t=1150) completes terminal error recording once with zero duplication.
  let reopened_outbox = KvTriggerOutbox::new(kv.clone());
  let seen = Rc::new(RefCell::new(Vec::new()));
  let disp = TriggerDispatcher::new(
    reopened_outbox.clone(),
    MockInvoker {
      outcome: TriggerOutcome::Reject {
        code: Box::from("EXEC_FAILED"),
        msg: Box::from("terminal after reopen"),
      },
      seen: Rc::clone(&seen),
    },
    SysErrorSink::new(kv.clone()),
  );
  assert_eq!(disp.dispatch_once(1050, 10).await.unwrap().polled, 0);
  let stats = disp.dispatch_once(1150, 10).await.unwrap();
  assert_eq!(stats.polled, 1);
  assert_eq!(stats.terminal_failed, 1);
  assert_eq!(stats.alert_loop_suppressed, 0);
  assert_eq!(reopened_outbox.next_due_ms().await.unwrap(), None);

  let err_prefix = tenant_main_prefix(tenant, sys_table_id::TRIGGER_ERROR);
  let err_end = prefix_upper(&err_prefix).unwrap();
  let err_rows = kv
    .scan(&KeyRange::forward(err_prefix, err_end, 10), None, None)
    .await
    .unwrap();
  assert_eq!(err_rows.len(), 1);
}

#[hio::test]
async fn gv5_56_cron_and_trigger_errors_do_not_overwrite_same_id() {
  let kv = MemKvStore::new();
  let sink = SysErrorSink::new(kv.clone());
  let tenant = TenantId::new(19).unwrap();

  let cron_fail = ErrorRecord {
    event_id: 1,
    tenant_id: tenant,
    target_path: Box::from("/ops/cron/cleanup"),
    err_code: Box::from("CRON_EXEC_FAILED"),
    err_msg: Box::from("cron failed"),
    ts: HlcTs::new(100, 0),
    attempt: 1,
  };
  let cron_timeout = ErrorRecord {
    event_id: 1,
    tenant_id: tenant,
    target_path: Box::from("/ops/cron/cleanup"),
    err_code: Box::from("CRON_EXEC_TIMEOUT"),
    err_msg: Box::from("cron timed out"),
    ts: HlcTs::new(200, 0),
    attempt: 2,
  };
  let trig_err = ErrorRecord {
    event_id: 1,
    tenant_id: tenant,
    target_path: Box::from("/ops/trigger/hook"),
    err_code: Box::from("TIMEOUT"),
    err_msg: Box::from("trigger timed out"),
    ts: HlcTs::new(100, 0),
    attempt: 1,
  };
  // Recording identical metadata twice must also probe to a fresh primary key.
  sink.record_error(cron_fail.clone()).await.unwrap();
  sink.record_error(cron_fail).await.unwrap();
  sink.record_error(cron_timeout).await.unwrap();
  sink.record_error(trig_err).await.unwrap();

  let err_prefix = tenant_main_prefix(tenant, sys_table_id::TRIGGER_ERROR);
  let err_end = prefix_upper(&err_prefix).unwrap();
  let err_rows = kv
    .scan(&KeyRange::forward(err_prefix, err_end, 16), None, None)
    .await
    .unwrap();
  assert_eq!(err_rows.len(), 4);
}
