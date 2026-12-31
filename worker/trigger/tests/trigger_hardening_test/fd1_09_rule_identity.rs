use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{
  cell::{Cell, RefCell},
  rc::Rc,
};

use anydb_mock_kv::spi::MemKvStore;
use anydb_rel_sys::{
  OutboxEntry, OutboxEntryKey, OutboxEnvelope, TRIGGER_ERROR_SCHEMA, TriggerErrorRecord,
  TriggerErrorRecordKey,
};
use anydb_spi_kv::{KeyRange, KvPair, KvStore};
use anydb_spi_rel::{RelKey, RelStaticTable, RelTxn, decode_static_row_with_aad};
use anydb_spi_tenant::{EventScope, sys_table_id};
use anydb_spi_type::{
  DatabaseId, EngineId, KeyspaceId, RowKeyAad, RowScratch, SchemaId, TableId, TenantId,
};
use anydb_spi_worker::{ErrorRecord, FnPath, TriggerEvent, TriggerOutcome};
use anydb_store::KvRelEngine;
use anydb_worker_trigger::{
  KvTriggerOutbox, RuleRouter, TriggerDispatcher, TriggerErr, TriggerOutbox, TriggerRule,
  WorkerInvoker,
};
use hlc_clock::HlcTs;

use super::common::{
  CountingInvoker, FailErrorStore, RecordingErrorSink, prefix_upper, tenant_main_prefix,
  write_outbox_entry,
};

struct RetryThenRejectInvoker;

impl WorkerInvoker for RetryThenRejectInvoker {
  async fn invoke_trigger(&self, _path: &FnPath, event: &TriggerEvent) -> TriggerOutcome {
    if event.attempt == 1 {
      TriggerOutcome::Retry {
        code: Box::from("TIMEOUT"),
        msg: Box::from("retry once"),
      }
    } else {
      TriggerOutcome::Reject {
        code: Box::from("REJECTED"),
        msg: Box::from("terminal reject"),
      }
    }
  }
}

fn rule_entry(
  tenant_id: u64,
  event_id: u64,
  rule_id: u64,
  max_depth: u8,
  payload: &[u8],
) -> OutboxEntry {
  let env = OutboxEnvelope {
    runner_tenant_id: tenant_id,
    engine_id: EngineId::S3.get(),
    source_path: String::from("s3/b/k"),
    event_kind: String::from("put"),
    trace_id: 99,
    inline_payload: payload.to_vec(),
    locator: Vec::new(),
    target_module: String::from("ops/cert/fd109"),
    target_sub_path: String::from("/"),
    target_version: None,
    max_depth,
    max_attempts: 2,
    base_backoff_ms: 100,
    is_alert_rule: false,
  };
  OutboxEntry {
    next_attempt_ms: 1_000,
    event_id,
    tenant_id,
    rule_id,
    hop_depth: 2,
    attempt: 1,
    payload: Vec::new(),
    truncated: false,
    enqueued_ms: 1_000,
    claim_owner: 0,
    claim_gen: 0,
  }
  .with_envelope(&env)
}

async fn scan_table_rows(kv: &MemKvStore, tenant_id: TenantId, table_id: TableId) -> Vec<KvPair> {
  let prefix = tenant_main_prefix(tenant_id, table_id);
  let end = prefix_upper(&prefix).unwrap();
  kv.scan(&KeyRange::forward(prefix, end, 32), None, None)
    .await
    .unwrap()
}

async fn load_err_row(
  kv: &MemKvStore,
  tenant_id: TenantId,
  error_id: u64,
) -> Option<TriggerErrorRecord> {
  let rel = KvRelEngine::new(kv.clone());
  rel.register_static_table(&TRIGGER_ERROR_SCHEMA);
  rel.register_table(TRIGGER_ERROR_SCHEMA.to_table_meta());
  let rtxn = rel
    .begin(
      tenant_id,
      DatabaseId::new(0),
      SchemaId::new(0),
      sys_table_id::TRIGGER_ERROR,
    )
    .await
    .unwrap();
  let row = TriggerErrorRecord::get(
    &rtxn,
    &TriggerErrorRecordKey {
      tenant_id: tenant_id.get(),
      error_id,
    },
  )
  .await
  .unwrap();
  rtxn.rollback().await.unwrap();
  row
}

#[hio::test]
async fn fd1_09_reschedule_and_terminal_error_preserve_rule_id_and_max_depth() {
  // Group 1: staged non-zero rule_id/max_depth -> Ack control (no error row) & direct Reject (keeps rule_id).
  let kv = MemKvStore::new();
  let t_ctrl = TenantId::new(81).unwrap();
  let ok_entry = rule_entry(t_ctrl.get(), 10_001, 701, 5, b"ok-bytes");
  write_outbox_entry(&kv, t_ctrl, &ok_entry).await;
  let staged_rows = scan_table_rows(&kv, t_ctrl, sys_table_id::OUTBOX).await;
  assert_eq!(staged_rows.len(), 1);
  let mut scratch = RowScratch::new();
  let decoded_ok = decode_static_row_with_aad::<OutboxEntry>(
    &staged_rows[0].val,
    &mut scratch,
    RowKeyAad::new(KeyspaceId::default(), &staged_rows[0].key),
  )
  .unwrap();
  assert_eq!(decoded_ok.event_id, 10_001);
  assert_eq!(decoded_ok.rule_id, 701);
  assert_eq!(decoded_ok.claim_gen, 0);
  let decoded_ok_env = decoded_ok.decode_envelope().unwrap();
  assert_eq!(decoded_ok_env.max_depth, 5);
  assert_eq!(decoded_ok_env.inline_payload, b"ok-bytes");

  let disp_ack = TriggerDispatcher::new(
    KvTriggerOutbox::new(kv.clone()),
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
  assert_eq!(
    disp_ack.dispatch_once(1_000, 10).await.unwrap().delivered,
    1
  );
  assert!(
    scan_table_rows(&kv, t_ctrl, sys_table_id::OUTBOX)
      .await
      .is_empty()
  );
  assert!(
    scan_table_rows(&kv, t_ctrl, sys_table_id::TRIGGER_ERROR)
      .await
      .is_empty()
  );

  let rej_entry = rule_entry(t_ctrl.get(), 10_002, 702, 6, b"rej-bytes");
  write_outbox_entry(&kv, t_ctrl, &rej_entry).await;
  let disp_rej = TriggerDispatcher::new(
    KvTriggerOutbox::new(kv.clone()),
    CountingInvoker {
      outcome_li: Rc::new(RefCell::new(vec![TriggerOutcome::Reject {
        code: Box::from("REJECTED"),
        msg: Box::from("direct reject"),
      }])),
      batch_reply_cnt: Cell::new(1),
      call_cnt: Rc::new(Cell::new(0)),
    },
    RecordingErrorSink {
      fail: Cell::new(false),
      rec_li: Rc::new(RefCell::new(Vec::new())),
    },
  );
  let rej_stats = disp_rej.dispatch_once(1_000, 10).await.unwrap();
  assert_eq!(rej_stats.terminal_failed, 1);
  assert_eq!(rej_stats.retried, 0);
  assert!(
    scan_table_rows(&kv, t_ctrl, sys_table_id::OUTBOX)
      .await
      .is_empty()
  );
  assert_eq!(
    scan_table_rows(&kv, t_ctrl, sys_table_id::TRIGGER_ERROR)
      .await
      .len(),
    1
  );
  let rej_err = load_err_row(&kv, t_ctrl, 10_002)
    .await
    .expect("direct reject writes trigger_error");
  assert_eq!(rej_err.rule_id, 702);
  assert_eq!(rej_err.event_id, 10_002);
  assert_eq!(rej_err.hop_depth, 2);
  assert_eq!(rej_err.code, 1009);

  // Group 2: reschedule preserves rule_id, max_depth, and payload; live rule change + late stale claim rejected.
  let kv2 = MemKvStore::new();
  let t_resched = TenantId::new(82).unwrap();
  let retry_entry = rule_entry(t_resched.get(), 10_003, 777, 7, b"retry-bytes");
  write_outbox_entry(&kv2, t_resched, &retry_entry).await;
  let ob_a = KvTriggerOutbox::new(kv2.clone());
  let ready_a = ob_a.poll_ready(1_000, 10).await.unwrap();
  let claim_old = ob_a.claim(&ready_a[0], 1_000, 50).await.unwrap().unwrap();
  ob_a.reschedule(&claim_old, 1_100, 2).await.unwrap();

  let resched_rows = scan_table_rows(&kv2, t_resched, sys_table_id::OUTBOX).await;
  assert_eq!(resched_rows.len(), 1);
  let outbox_prefix = tenant_main_prefix(t_resched, sys_table_id::OUTBOX);
  let resched_pk = OutboxEntryKey::decode(&resched_rows[0].key[outbox_prefix.len()..]).unwrap();
  assert_eq!(resched_pk.next_attempt_ms, 1_100);
  assert_eq!(resched_pk.event_id, 10_003);
  let resched_entry = decode_static_row_with_aad::<OutboxEntry>(
    &resched_rows[0].val,
    &mut scratch,
    RowKeyAad::new(KeyspaceId::default(), &resched_rows[0].key),
  )
  .unwrap();
  assert_eq!(resched_entry.rule_id, 777);
  assert_eq!(resched_entry.attempt, 2);
  assert_eq!(resched_entry.claim_owner, 0);
  assert_eq!(resched_entry.claim_gen, 1);
  assert_eq!(resched_entry.payload, retry_entry.payload);
  assert_eq!(resched_entry.event_id, retry_entry.event_id);
  assert_eq!(resched_entry.tenant_id, retry_entry.tenant_id);
  assert_eq!(resched_entry.hop_depth, retry_entry.hop_depth);
  assert_eq!(resched_entry.truncated, retry_entry.truncated);
  assert_eq!(resched_entry.enqueued_ms, retry_entry.enqueued_ms);
  let resched_env = resched_entry.decode_envelope().unwrap();
  assert_eq!(resched_env.max_depth, 7);
  assert_eq!(resched_env.inline_payload, b"retry-bytes");

  let mut router = RuleRouter::new();
  router
    .add_rule(TriggerRule {
      rule_id: 999,
      tenant_id: t_resched.get(),
      scope: EventScope::SelfOnly,
      source_pattern: Box::from("s3/b/k#put"),
      target_path: FnPath::parse_single(t_resched, "/ops/cert/changed", None).unwrap(),
      is_alert_rule: false,
      max_attempts: 5,
      base_backoff_ms: 250,
    })
    .unwrap();
  let matched = router.match_event(t_resched.get(), "s3/b/k", "put");
  assert_eq!(matched.len(), 1);
  assert_eq!(matched[0].rule_id, 999);

  let ob_b = KvTriggerOutbox::new(kv2.clone());
  let ready_b = ob_b.poll_ready(1_100, 10).await.unwrap();
  let claim_new = ob_b.claim(&ready_b[0], 1_100, 50).await.unwrap().unwrap();
  assert_eq!(claim_new.claim_gen, 2);
  let late_rec = ErrorRecord {
    event_id: 10_003,
    tenant_id: t_resched,
    target_path: Box::from("/ops/cert/fd109"),
    err_code: Box::from("REJECTED"),
    err_msg: Box::from("stale"),
    ts: HlcTs::new(1_100, 0),
    attempt: 2,
  };
  assert!(matches!(
    ob_a.ack(&claim_old).await,
    Err(TriggerErr::ClaimFenced)
  ));
  assert!(matches!(
    ob_a.reschedule(&claim_old, 1_200, 3).await,
    Err(TriggerErr::ClaimFenced)
  ));
  assert!(matches!(
    ob_a.complete_terminal(&claim_old, &late_rec).await,
    Err(TriggerErr::ClaimFenced)
  ));
  assert!(
    ob_b
      .complete_terminal_with_hop(&claim_new, &late_rec, 2)
      .await
      .unwrap()
  );
  let err_b = load_err_row(&kv2, t_resched, 10_003).await.unwrap();
  assert_eq!(err_b.rule_id, 777);
  assert_ne!(err_b.rule_id, matched[0].rule_id);
  assert_eq!(err_b.hop_depth, 2);
  assert!(
    scan_table_rows(&kv2, t_resched, sys_table_id::OUTBOX)
      .await
      .is_empty()
  );
  assert_eq!(
    scan_table_rows(&kv2, t_resched, sys_table_id::TRIGGER_ERROR)
      .await
      .len(),
    1
  );

  // Group 3: 3 rounds of Retry -> Reschedule -> atomic terminal failure -> recovery preserving rule_id.
  for round in 0..3_u64 {
    let inner = MemKvStore::new();
    let fail = Rc::new(Cell::new(false));
    let store = FailErrorStore::new(inner.clone(), Rc::clone(&fail));
    let tid = TenantId::new(90 + round).unwrap();
    let eid = 20_000 + round;
    let rid = 800 + round;
    let entry = rule_entry(tid.get(), eid, rid, 7, b"atom-bytes");
    write_outbox_entry(&inner, tid, &entry).await;

    let disp1 = TriggerDispatcher::new(
      KvTriggerOutbox::new(store.clone()),
      RetryThenRejectInvoker,
      RecordingErrorSink {
        fail: Cell::new(false),
        rec_li: Rc::new(RefCell::new(Vec::new())),
      },
    )
    .with_lease_ms(50);
    assert_eq!(disp1.dispatch_once(1_000, 10).await.unwrap().retried, 1);

    let disp2 = TriggerDispatcher::new(
      KvTriggerOutbox::new(store.clone()),
      RetryThenRejectInvoker,
      RecordingErrorSink {
        fail: Cell::new(false),
        rec_li: Rc::new(RefCell::new(Vec::new())),
      },
    )
    .with_lease_ms(50);

    // Suspend and drop disp2 before the terminal commit; the outbox row must stay intact.
    store.yield_nth_outbox_commit.set(3);
    {
      let mut fut = pin!(disp2.dispatch_once(1_100, 10));
      let mut cx = Context::from_waker(Waker::noop());
      assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
    }
    let drop_outbox = scan_table_rows(&inner, tid, sys_table_id::OUTBOX).await;
    assert_eq!(drop_outbox.len(), 1);
    let drop_entry = decode_static_row_with_aad::<OutboxEntry>(
      &drop_outbox[0].val,
      &mut scratch,
      RowKeyAad::new(KeyspaceId::default(), &drop_outbox[0].key),
    )
    .unwrap();
    assert_eq!(drop_entry.rule_id, rid);
    assert_eq!(drop_entry.attempt, 2);
    assert_eq!(drop_entry.decode_envelope().unwrap().max_depth, 7);
    assert!(load_err_row(&inner, tid, eid).await.is_none());

    fail.set(true);
    assert!(matches!(
      disp2.dispatch_once(1_150, 10).await,
      Err(TriggerErr::Store(_))
    ));
    let mid_outbox = scan_table_rows(&inner, tid, sys_table_id::OUTBOX).await;
    assert_eq!(mid_outbox.len(), 1);
    let mid_entry = decode_static_row_with_aad::<OutboxEntry>(
      &mid_outbox[0].val,
      &mut scratch,
      RowKeyAad::new(KeyspaceId::default(), &mid_outbox[0].key),
    )
    .unwrap();
    assert_eq!(mid_entry.rule_id, rid);
    assert_eq!(mid_entry.attempt, 2);
    assert_eq!(mid_entry.decode_envelope().unwrap().max_depth, 7);
    assert!(load_err_row(&inner, tid, eid).await.is_none());

    fail.set(false);
    assert_eq!(
      disp2
        .dispatch_once(1_200, 10)
        .await
        .unwrap()
        .terminal_failed,
      1
    );
    assert!(
      scan_table_rows(&inner, tid, sys_table_id::OUTBOX)
        .await
        .is_empty()
    );
    assert_eq!(
      scan_table_rows(&inner, tid, sys_table_id::TRIGGER_ERROR)
        .await
        .len(),
      1
    );
    let fin_err = load_err_row(&inner, tid, eid).await.unwrap();
    assert_eq!(fin_err.rule_id, rid);
    assert_eq!(fin_err.event_id, eid);
    assert_eq!(fin_err.hop_depth, 2);
    assert!(fin_err.message.contains("attempt=2"));
    assert_eq!(disp2.dispatch_once(2_000, 10).await.unwrap().polled, 0);
  }
}
