//! Single-transaction CAS commit-point fault injection tests for RV28_04.

use core::{
  future::Future,
  hint::spin_loop,
  pin::{Pin, pin},
  ptr::null,
  task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
};

use anydb_mail_core::{
  ClaimOutboxReq, CompleteOutboxReq, DeadLetterOutboxReq, Error as CoreErr, MailPlane,
  OUTBOX_FAILED, OUTBOX_LEASED, OUTBOX_PENDING, ObjBlobRef, OutboxReq, TransferOutboxReq,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_rel::{RelErr, RelTxn};
use anydb_spi_type::TenantId;

const FENCE_PREFIX: &[u8] = b"mr:outbox:fence:";

fn noop_waker() -> Waker {
  unsafe fn clone(_: *const ()) -> RawWaker {
    RawWaker::new(null(), &VTABLE)
  }
  unsafe fn noop(_: *const ()) {}
  static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, noop, noop, noop);
  // SAFETY: vtable functions are stateless no-ops with static lifetime.
  unsafe { Waker::from_raw(RawWaker::new(null(), &VTABLE)) }
}

fn block_on<F: Future>(fut: F) -> F::Output {
  let waker = noop_waker();
  let mut cx = Context::from_waker(&waker);
  let mut fut = pin!(fut);
  loop {
    match Pin::as_mut(&mut fut).poll(&mut cx) {
      Poll::Ready(val) => return val,
      Poll::Pending => spin_loop(),
    }
  }
}

fn tenant(id: u64) -> TenantId {
  TenantId::new(id).expect("non-zero tenant")
}

#[test]
fn rv28_04_commit_point_fault_injection_on_all_four_transitions_is_atomic() {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let plane = MailPlane::new(store.clone(), MemObjStore::new()).expect("plane");
    let tenant_id = tenant(2);
    let pool = plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("pool");
    let (domain, _) = plane
      .create_domain(tenant_id, "example.com", 1, pool.pool_id, 1)
      .await
      .expect("domain");
    let rcpt = vec![String::from("u@dest.example")];
    let task = plane
      .create_outbox(&OutboxReq {
        tenant_id,
        domain_id: domain.domain_id,
        account_id: None,
        message_id: 701,
        envelope_from: "sender@example.com",
        rcpt_domain: "dest.example",
        rcpt_to_li: &rcpt,
        raw_blob_ref: ObjBlobRef::default(),
        trace_id: 11,
        hop_depth: 0,
        now_ms: 1_000,
      })
      .await
      .expect("create outbox");
    assert_eq!(task.fence_token, 0);

    // 1. CLAIM commit-point failure leaves OutboxRecord and dispatch index untouched.
    let mut claim_txn = plane.begin_outbox_txn(tenant_id).await.expect("begin");
    let claim_req = ClaimOutboxReq {
      tenant_id,
      outbox_id: task.outbox_id,
      shard_bucket: task.shard_bucket,
      host_id: 1,
      lease_ms: 500,
      max_retry: 2,
      now_ms: 1_000,
    };
    let staged_claim = plane
      .apply_claim_outbox_in_txn(&mut claim_txn, &claim_req)
      .await
      .expect("stage claim");
    assert_eq!(staged_claim.state, OUTBOX_LEASED);
    assert_eq!(staged_claim.fence_token, 1);
    store.set_epoch(2);
    assert!(matches!(claim_txn.commit().await, Err(RelErr::Kv(_))));

    let after_claim_fail = plane
      .get_outbox(tenant_id, task.outbox_id)
      .await
      .expect("get")
      .expect("exists");
    assert_eq!(after_claim_fail.state, OUTBOX_PENDING);
    assert_eq!(after_claim_fail.fence_token, 0);
    assert_eq!(after_claim_fail.attempt_cnt, 0);
    assert_eq!(after_claim_fail.lease_owner_host_id, 0);
    assert_eq!(after_claim_fail.lease_until_ms, 0);
    assert_eq!(
      plane
        .scan_due_outbox_ids(tenant_id, task.shard_bucket, 1_000, 16)
        .await
        .expect("due scan"),
      vec![task.outbox_id]
    );

    let claimed = plane
      .claim_outbox_in_txn(&claim_req)
      .await
      .expect("claim ok");
    assert_eq!(claimed.state, OUTBOX_LEASED);
    assert_eq!(claimed.fence_token, 1);
    assert_eq!(claimed.attempt_cnt, 1);
    assert_eq!(claimed.lease_owner_host_id, 1);
    assert_eq!(claimed.lease_until_ms, 1_500);

    // 2. COMPLETE commit-point failure leaves OutboxRecord and index untouched.
    let mut complete_txn = plane.begin_outbox_txn(tenant_id).await.expect("begin");
    let complete_req = CompleteOutboxReq {
      tenant_id,
      outbox_id: task.outbox_id,
      host_id: 1,
      fence_token: 1,
      next_state: OUTBOX_PENDING,
      next_attempt_ms: 1_100,
      last_smtp_code: Some(451),
      last_err_code: 451,
      mx_host: Some("mx1.dest.example"),
      src_ip: None,
      now_ms: 1_050,
    };
    plane
      .apply_complete_outbox_in_txn(&mut complete_txn, &complete_req)
      .await
      .expect("stage complete");
    store.set_epoch(3);
    assert!(matches!(complete_txn.commit().await, Err(RelErr::Kv(_))));

    let after_complete_fail = plane
      .get_outbox(tenant_id, task.outbox_id)
      .await
      .expect("get")
      .expect("exists");
    assert_eq!(after_complete_fail.state, OUTBOX_LEASED);
    assert_eq!(after_complete_fail.fence_token, 1);
    assert_eq!(after_complete_fail.lease_owner_host_id, 1);
    assert_eq!(after_complete_fail.lease_until_ms, 1_500);
    assert!(after_complete_fail.last_mx_host.is_empty());
    assert_eq!(
      plane
        .scan_due_outbox_ids(tenant_id, task.shard_bucket, 1_000, 16)
        .await
        .expect("dispatch index stays untouched"),
      vec![task.outbox_id]
    );

    let completed = plane
      .complete_outbox_in_txn(&complete_req)
      .await
      .expect("complete ok");
    assert_eq!(completed.state, OUTBOX_PENDING);
    assert_eq!(completed.fence_token, 2);
    assert_eq!(completed.last_mx_host, "mx1.dest.example");

    // 3. TRANSFER commit-point failure leaves OutboxRecord and index untouched.
    let mut xfer_txn = plane.begin_outbox_txn(tenant_id).await.expect("begin");
    let xfer_req = TransferOutboxReq {
      tenant_id,
      outbox_id: task.outbox_id,
      new_host_id: 2,
      now_ms: 1_080,
    };
    plane
      .apply_transfer_outbox_in_txn(&mut xfer_txn, &xfer_req)
      .await
      .expect("stage xfer");
    store.set_epoch(4);
    assert!(matches!(xfer_txn.commit().await, Err(RelErr::Kv(_))));

    let after_xfer_fail = plane
      .get_outbox(tenant_id, task.outbox_id)
      .await
      .expect("get")
      .expect("exists");
    assert_eq!(after_xfer_fail.state, OUTBOX_PENDING);
    assert_eq!(after_xfer_fail.fence_token, 2);
    assert_eq!(after_xfer_fail.lease_owner_host_id, 0);
    assert_eq!(after_xfer_fail.next_attempt_ms, 1_100);

    let xferred = plane
      .transfer_outbox_in_txn(&xfer_req)
      .await
      .expect("xfer ok");
    assert_eq!(xferred.state, OUTBOX_PENDING);
    assert_eq!(xferred.fence_token, 3);
    assert_eq!(xferred.lease_owner_host_id, 2);
    assert_eq!(xferred.next_attempt_ms, 1_080);

    // Host 2 claims attempt 2 (max_retry=2) -> fence_token=4, lease_until_ms=1_580.
    let claimed2 = plane
      .claim_outbox_in_txn(&ClaimOutboxReq {
        tenant_id,
        outbox_id: task.outbox_id,
        shard_bucket: task.shard_bucket,
        host_id: 2,
        lease_ms: 500,
        max_retry: 2,
        now_ms: 1_080,
      })
      .await
      .expect("claim2");
    assert_eq!(claimed2.fence_token, 4);
    assert_eq!(claimed2.attempt_cnt, 2);

    // 4. DEAD_LETTER commit-point failure leaves OutboxRecord and index untouched.
    let mut dead_txn = plane.begin_outbox_txn(tenant_id).await.expect("begin");
    let dead_req = DeadLetterOutboxReq {
      tenant_id,
      outbox_id: task.outbox_id,
      shard_bucket: task.shard_bucket,
      host_id: 2,
      max_retry: 2,
      now_ms: 1_580,
    };
    plane
      .apply_dead_letter_outbox_in_txn(&mut dead_txn, &dead_req)
      .await
      .expect("stage dead");
    store.set_epoch(5);
    assert!(matches!(dead_txn.commit().await, Err(RelErr::Kv(_))));

    let after_dead_fail = plane
      .get_outbox(tenant_id, task.outbox_id)
      .await
      .expect("get")
      .expect("exists");
    assert_eq!(after_dead_fail.state, OUTBOX_LEASED);
    assert_eq!(after_dead_fail.fence_token, 4);
    assert_eq!(after_dead_fail.lease_owner_host_id, 2);
    assert_eq!(after_dead_fail.lease_until_ms, 1_580);
    assert_eq!(
      plane
        .scan_due_outbox_ids(tenant_id, task.shard_bucket, 1_580, 16)
        .await
        .expect("still due before dead-letter commit"),
      vec![task.outbox_id]
    );

    let dead = plane
      .dead_letter_outbox_in_txn(&dead_req)
      .await
      .expect("dead ok");
    assert_eq!(dead.state, OUTBOX_FAILED);
    assert_eq!(dead.fence_token, 5);
    assert_eq!(dead.next_attempt_ms, u64::MAX);
    assert!(
      plane
        .scan_due_outbox_ids(tenant_id, task.shard_bucket, u64::MAX - 1, 16)
        .await
        .expect("no due after dead")
        .is_empty()
    );
    assert!(
      plane
        .scan_future_outbox_ids(tenant_id, task.shard_bucket, 0, 16)
        .await
        .expect("no future after dead")
        .is_empty()
    );

    let all_kv = store
      .scan(
        &KeyRange::forward(Vec::new(), Vec::new(), usize::MAX),
        None,
        None,
      )
      .await
      .expect("raw scan");
    assert!(
      all_kv
        .iter()
        .all(|pair| !pair.key.starts_with(FENCE_PREFIX))
    );
  }));
}

#[test]
fn rv28_04_concurrent_occ_commit_conflict_preserves_winner_state() {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let plane = MailPlane::new(store.clone(), MemObjStore::new()).expect("plane");
    let tenant_id = tenant(3);
    let pool = plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("pool");
    let (domain, _) = plane
      .create_domain(tenant_id, "example.com", 1, pool.pool_id, 1)
      .await
      .expect("domain");
    let rcpt = vec![String::from("u@occ.example")];
    let task = plane
      .create_outbox(&OutboxReq {
        tenant_id,
        domain_id: domain.domain_id,
        account_id: None,
        message_id: 702,
        envelope_from: "sender@example.com",
        rcpt_domain: "occ.example",
        rcpt_to_li: &rcpt,
        raw_blob_ref: ObjBlobRef::default(),
        trace_id: 12,
        hop_depth: 0,
        now_ms: 2_000,
      })
      .await
      .expect("create outbox");

    // Host 1 starts a claim txn and reads fence_token=0.
    let mut stale_txn = plane
      .begin_outbox_txn(tenant_id)
      .await
      .expect("begin stale");
    plane
      .apply_claim_outbox_in_txn(
        &mut stale_txn,
        &ClaimOutboxReq {
          tenant_id,
          outbox_id: task.outbox_id,
          shard_bucket: task.shard_bucket,
          host_id: 1,
          lease_ms: 500,
          max_retry: 3,
          now_ms: 2_000,
        },
      )
      .await
      .expect("stage stale claim");

    // Host 2 commits a transfer concurrently before stale_txn commits.
    let winner = plane
      .transfer_outbox_in_txn(&TransferOutboxReq {
        tenant_id,
        outbox_id: task.outbox_id,
        new_host_id: 2,
        now_ms: 2_010,
      })
      .await
      .expect("transfer winner");
    assert_eq!(winner.fence_token, 1);

    // Committing stale_txn must be rejected by OCC conflict, keeping Host 2's state intact.
    assert!(matches!(stale_txn.commit().await, Err(RelErr::Kv(_))));
    let cur = plane
      .get_outbox(tenant_id, task.outbox_id)
      .await
      .expect("get")
      .expect("exists");
    assert_eq!(cur.state, OUTBOX_PENDING);
    assert_eq!(cur.fence_token, 1);
    assert_eq!(cur.lease_owner_host_id, 2);
    assert_eq!(cur.attempt_cnt, 0);

    // Subsequent claim by wrong host 1 is rejected with Conflict by single-txn CAS.
    let wrong_host = plane
      .claim_outbox_in_txn(&ClaimOutboxReq {
        tenant_id,
        outbox_id: task.outbox_id,
        shard_bucket: task.shard_bucket,
        host_id: 1,
        lease_ms: 500,
        max_retry: 3,
        now_ms: 2_020,
      })
      .await;
    assert!(matches!(wrong_host, Err(CoreErr::Conflict)));
  }));
}
