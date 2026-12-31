use std::{
  cell::{Cell, RefCell},
  future::Future,
  pin::pin,
  rc::Rc,
  task::{Context, Poll, Waker},
};

use anydb_mock_kv::spi::MemKvStore;
use anydb_rel_sys::{OutboxEntry, TriggerErrorRecord};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use anydb_spi_rel::{RelKey, RelRow, decode_static_row_with_aad};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{KeyspaceId, RowKeyAad, RowScratch, TableId, TenantId};
use anydb_spi_worker::{ErrorRecord, FnPath, TriggerOutcome};
use anydb_worker_trigger::{KvTriggerOutbox, TriggerDispatcher, TriggerErr, TriggerOutbox};
use hlc_clock::HlcTs;

use super::common::{
  CountingInvoker, FailErrorStore, RecordingErrorSink, decode_row_key, prefix_upper, sample_item,
  tenant_main_prefix, tenant_row_key,
};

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
  assert!(matches!(
    disp.dispatch_once(1000, 10).await,
    Err(TriggerErr::Store(_))
  ));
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
  let mut scratch = RowScratch::new();
  let err_row = decode_static_row_with_aad::<TriggerErrorRecord>(
    &rows[0].val,
    &mut scratch,
    RowKeyAad::new(KeyspaceId::default(), &rows[0].key),
  )
  .unwrap();
  assert_eq!(err_row.rule_id, 0);
  assert_eq!(err_row.event_id, 33);
  assert_eq!(err_row.error_id, 33);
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
  let entry = decode_static_row_with_aad::<OutboxEntry>(
    &rows[0].val,
    &mut scratch,
    RowKeyAad::new(KeyspaceId::default(), &rows[0].key),
  )
  .unwrap();
  let env = entry.decode_envelope().unwrap();
  assert_eq!(entry.tenant_id, 7);
  assert_eq!(env.runner_tenant_id, 7);
  assert_eq!(env.target_module, "ops/cert/dispatch");
  assert_eq!(env.target_sub_path, "/");
}

#[hio::test]
async fn if34_shared_store_claim_takeover_fences_stale_owner() {
  let kv = MemKvStore::new();
  let ob_a = KvTriggerOutbox::new(kv.clone());
  let ob_b = KvTriggerOutbox::new(kv.clone());
  assert_ne!(
    ob_a.owner_id().expect("csprng owner"),
    ob_b.owner_id().expect("csprng owner")
  );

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
  assert_eq!(claim_a.claim_owner, ob_a.owner_id().expect("csprng owner"));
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
  assert_eq!(claim_b.claim_owner, ob_b.owner_id().expect("csprng owner"));
  assert_eq!(claim_b.claim_gen, 2);

  // Stale owner is fenced on ack, reschedule, and complete_terminal.
  assert!(matches!(
    ob_a.ack(&claim_a).await,
    Err(TriggerErr::ClaimFenced)
  ));
  assert!(matches!(
    ob_a.reschedule(&claim_a, 999, 2).await,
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
  outbox.notify_tenant_committed(TenantId::new(7).unwrap());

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
  outbox.notify_tenant_committed(TenantId::new(7).unwrap());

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
    outbox.notify_tenant_committed(TenantId::new(7).unwrap());

    // 1st begin = poll_ready (no commit), 2nd = 1st item claim (succeeds), 3rd = 2nd item claim (fails).
    store.fail_nth_outbox_commit.set(3);
    let err = disp.dispatch_once(base_ms, 10).await;
    assert!(
      matches!(err, Err(TriggerErr::Store(_))),
      "round {round} must propagate 2nd claim error, got {err:?}"
    );

    // After 1st item lease expires, the SAME dispatcher instance must recover both with zero backlog.
    let recovered = disp.dispatch_once(base_ms + 50, 10).await.unwrap();
    assert_eq!(recovered.delivered, 2);
    assert_eq!(outbox.next_due_ms().await.unwrap(), None);
  }
}

#[hio::test]
async fn gv4_91_sequential_instances_on_one_core_draw_distinct_claim_owners() {
  let kv = MemKvStore::new();
  let mut item = sample_item(9101, "/ops/cert/dispatch", 1, 100);
  item.next_attempt_ms = 200;
  {
    let seeder = KvTriggerOutbox::new(kv.clone());
    let mut txn = kv.begin(None).await.unwrap();
    seeder.enqueue_in_txn(&mut txn, &item).unwrap();
    txn
      .commit(&[kv.shard_fence(b"outbox").unwrap()], None)
      .await
      .unwrap();
  }

  // Each iteration builds and drops one instance on this core before the next one starts, so the
  // allocator may recycle the freed heap block that the old pointer-derived owner collided on.
  let mut claim_owner_li = Vec::new();
  for round in 0..8_u64 {
    let now_ms = 200 + round * 50;
    let outbox = KvTriggerOutbox::new(kv.clone());
    let owner = outbox.owner_id().expect("csprng owner");
    assert_ne!(owner, 0);
    let ready = outbox.poll_ready(now_ms, 10).await.unwrap();
    assert_eq!(ready.len(), 1);
    let claim = outbox
      .claim(&ready[0], now_ms, 50)
      .await
      .unwrap()
      .expect("expired lease is claimable");
    assert_eq!(claim.claim_owner, owner);
    claim_owner_li.push(claim.claim_owner);
  }
  let mut sorted = claim_owner_li.clone();
  sorted.sort_unstable();
  sorted.dedup();
  assert_eq!(sorted.len(), claim_owner_li.len());
}
