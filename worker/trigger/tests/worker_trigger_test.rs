use std::{cell::RefCell, mem::size_of, rc::Rc};

use anydb_kv_mock::spi::MemKvStore;
use anydb_kv_spi::{HlcTs, KeyRange, KvStore, KvTxn};
use anydb_worker_host::{ERROR_KEY_PREFIX, KvErrorSink};
use anydb_worker_spi::{FnPath, TriggerEvent, TriggerSource, WorkerReq, WorkerRes, WorkerResult};
use anydb_worker_trigger::{
  KvTriggerOutbox, OutboxItem, RuleRouter, TriggerDispatcher, TriggerErr, TriggerOutbox,
  TriggerRule, WorkerInvoker,
};

type SeenReqLi = Rc<RefCell<Vec<(String, WorkerReq)>>>;

#[derive(Clone)]
struct MockInvoker {
  status: u16,
  seen: SeenReqLi,
}

impl WorkerInvoker for MockInvoker {
  async fn invoke(&self, path: &FnPath, req: WorkerReq) -> WorkerResult<WorkerRes> {
    self
      .seen
      .borrow_mut()
      .push((path.module.as_ref().to_owned(), req));
    Ok(WorkerRes {
      status: self.status,
      header_li: Vec::new(),
      body: Vec::new(),
    })
  }
}

fn sample_item(event_id: u64, is_alert_rule: bool, max_retry: u32) -> OutboxItem {
  OutboxItem {
    event: TriggerEvent {
      event_id,
      source: TriggerSource::Pg,
      source_path: Box::from("pg/ops/cert/cert"),
      event_kind: Box::from("insert"),
      ts: HlcTs::new(1000, 1),
      attempt: 1,
      payload: b"{\"domain\":\"a.example\"}".to_vec(),
    },
    tenant_id: 7,
    target_path: FnPath::parse_bundle(7, "ops/cert", "/ops/cert/dispatch", None).unwrap(),
    is_alert_rule,
    next_attempt_ms: 1000,
    max_retry,
    base_backoff_ms: 100,
  }
}

#[hio::test]
async fn rule_router_tx_rollback_commit_backoff_and_alert_loop_guard() {
  assert!(size_of::<TriggerErr>() <= 96);

  // Rule matching: exact PG table & wildcard object prefix.
  let mut router = RuleRouter::new();
  router
    .add_rule(TriggerRule {
      rule_id: 1,
      tenant_id: 7,
      source_pattern: Box::from("pg/ops/cert/cert#insert"),
      target_path: FnPath::parse_single(7, "/ops/cert/dispatch", None).unwrap(),
      is_alert_rule: false,
      max_retry: 3,
      base_backoff_ms: 100,
    })
    .unwrap();
  router
    .add_rule(TriggerRule {
      rule_id: 2,
      tenant_id: 7,
      source_pattern: Box::from("obj/certs/prod/*#put"),
      target_path: FnPath::parse_single(7, "/ops/cert/sync", None).unwrap(),
      is_alert_rule: false,
      max_retry: 2,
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

  // Committed transaction delivers POST with event headers.
  let mut tx_ok = kv.begin(None).await.unwrap();
  outbox
    .enqueue_in_txn(&mut tx_ok, &sample_item(2, false, 2))
    .unwrap();
  tx_ok.commit(None).await.unwrap();

  let seen = Rc::new(RefCell::new(Vec::new()));
  let disp_ok = TriggerDispatcher::new(
    outbox.clone(),
    MockInvoker {
      status: 200,
      seen: Rc::clone(&seen),
    },
    KvErrorSink::new(kv.clone()),
  );
  let stats = disp_ok.dispatch_once(1000, 10).await.unwrap();
  assert_eq!(stats.delivered, 1);
  assert_eq!(seen.borrow().len(), 1);
  assert!(
    seen.borrow()[0]
      .1
      .header_li
      .iter()
      .any(|h| &*h.name == "x-anydb-event-id" && &*h.val == "2")
  );

  // 503 retries with exponential backoff until max_retry=2, then emits ErrorRecord.
  let mut tx_retry = kv.begin(None).await.unwrap();
  outbox
    .enqueue_in_txn(&mut tx_retry, &sample_item(3, false, 2))
    .unwrap();
  tx_retry.commit(None).await.unwrap();

  let disp_503 = TriggerDispatcher::new(
    outbox.clone(),
    MockInvoker {
      status: 503,
      seen: Rc::clone(&seen),
    },
    KvErrorSink::new(kv.clone()),
  );
  let r1 = disp_503.dispatch_once(1000, 10).await.unwrap();
  assert_eq!(r1.retried, 1);
  assert_eq!(r1.terminal_failed, 0);
  // Before backoff window (1000 + 100 = 1100), not polled.
  assert_eq!(disp_503.dispatch_once(1050, 10).await.unwrap().polled, 0);
  let r2 = disp_503.dispatch_once(1100, 10).await.unwrap();
  assert_eq!(r2.terminal_failed, 1);

  let err_rows = kv
    .scan(
      &KeyRange::forward(ERROR_KEY_PREFIX.as_bytes(), b"sys/erz", 10),
      None,
      None,
    )
    .await
    .unwrap();
  assert_eq!(err_rows.len(), 1);
  assert!(String::from_utf8_lossy(&err_rows[0].val).contains("HTTP_503"));

  // Failing alert rule suppresses ErrorSink recursion.
  let mut tx_alert = kv.begin(None).await.unwrap();
  outbox
    .enqueue_in_txn(&mut tx_alert, &sample_item(4, true, 1))
    .unwrap();
  tx_alert.commit(None).await.unwrap();
  let ra = disp_503.dispatch_once(1200, 10).await.unwrap();
  assert_eq!(ra.terminal_failed, 1);
  assert_eq!(ra.alert_loop_suppressed, 1);
  let err_rows_after = kv
    .scan(
      &KeyRange::forward(ERROR_KEY_PREFIX.as_bytes(), b"sys/erz", 10),
      None,
      None,
    )
    .await
    .unwrap();
  assert_eq!(err_rows_after.len(), 1);
}
