//! Regression tests for RV28_04: single-transaction CAS outbox fencing,
//! commit-point fault injection, interleaved stale-lease rejection,
//! zero `mr:outbox:fence` bypass keys, `put_outbox` guard, and bounded `ProviderShaper`.

use core::{
  future::Future,
  hint::spin_loop,
  pin::{Pin, pin},
  ptr::null,
  task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
};

use anydb_mail_core::{
  Error as CoreErr, MailPlane, OUTBOX_DELIVERED, OUTBOX_FAILED, OUTBOX_LEASED, OUTBOX_PENDING,
  ObjBlobRef, OutboxReq,
};
use anydb_mail_route::{
  AttemptOutcome, AttemptReport, Error as RouteErr, MailOutboxScheduler, ProviderKind,
  ProviderRule, ProviderShaper, SchedulerCfg,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{KeyRange, KvStore};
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

fn make_outbox<'a>(
  domain_id: u64,
  rcpt_domain: &'a str,
  rcpt_to_li: &'a [String],
  now_ms: u64,
) -> OutboxReq<'a> {
  OutboxReq {
    tenant_id: tenant(2),
    domain_id,
    account_id: None,
    message_id: 901,
    envelope_from: "sender@example.com",
    rcpt_domain,
    rcpt_to_li,
    raw_blob_ref: ObjBlobRef::default(),
    trace_id: 77,
    hop_depth: 0,
    now_ms,
  }
}

#[test]
fn rv28_04_scheduler_lifecycle_and_zero_bypass_keys() {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let plane = MailPlane::new(store.clone(), MemObjStore::new()).expect("plane");
    let root = TenantId::ROOT;
    let tenant_id = tenant(2);
    let pool = plane
      .create_ip_pool(root, "default", true, true, 1)
      .await
      .expect("pool");
    let (domain, _) = plane
      .create_domain(tenant_id, "example.com", 1, pool.pool_id, 1)
      .await
      .expect("domain");
    let rcpt = vec![String::from("u@dest.example")];
    let task = plane
      .create_outbox(&make_outbox(domain.domain_id, "dest.example", &rcpt, 1_000))
      .await
      .expect("create outbox");
    assert_eq!(task.fence_token, 0);
    assert_eq!(
      plane
        .scan_due_outbox_ids(tenant_id, task.shard_bucket, 1_000, 16)
        .await
        .expect("due scan"),
      vec![task.outbox_id]
    );

    let mut sched = MailOutboxScheduler::new(SchedulerCfg {
      shard_bucket: task.shard_bucket,
      host_id: 1,
      lease_ms: 500,
      max_retry: 2,
      base_backoff_ms: 100,
      max_backoff_ms: 1_000,
    });
    sched.notify_due(1_000);

    // 1. Claim -> atomic fence_token=1, lease held until 1_500.
    let claimed1 = sched
      .tick_fenced(&plane, tenant_id, 1_000)
      .await
      .expect("claim1");
    assert_eq!(claimed1.len(), 1);
    assert_eq!(claimed1[0].fence_token, 1);
    assert_eq!(claimed1[0].record.fence_token, 1);
    assert_eq!(claimed1[0].record.state, OUTBOX_LEASED);
    assert_eq!(sched.shaper().active_cnt("dest.example"), 1);
    assert_eq!(
      plane
        .scan_due_outbox_ids(tenant_id, task.shard_bucket, 1_000, 16)
        .await
        .expect("due index still matches next_attempt_ms=1000"),
      vec![task.outbox_id]
    );

    // Rejected scheduler completion (stale fence) must leave shaper active slot and OutboxRecord untouched.
    let stale_complete_err = sched
      .complete_attempt_with_diag(
        &plane,
        tenant_id,
        &AttemptReport {
          outbox_id: task.outbox_id,
          outcome: AttemptOutcome::Retryable,
          host_id: 1,
          fence_token: 99,
          smtp_code: Some(451),
          err_code: 451,
          now_ms: 1_050,
          mx_host: Some("mx1.dest.example".to_owned()),
          src_ip: None,
        },
        "4.3.0 temporary error",
      )
      .await
      .expect_err("stale fence complete must fail");
    assert!(matches!(stale_complete_err, RouteErr::StaleLease));
    assert_eq!(sched.shaper().active_cnt("dest.example"), 1);

    let after_stale = plane
      .get_outbox(tenant_id, task.outbox_id)
      .await
      .expect("get")
      .expect("exists");
    assert_eq!(after_stale.state, OUTBOX_LEASED);
    assert_eq!(after_stale.fence_token, 1);
    assert!(after_stale.last_mx_host.is_empty());

    // 2. Retryable complete -> atomic OUTBOX_PENDING with fence_token=2.
    let retry_ok = sched
      .complete_attempt_with_diag(
        &plane,
        tenant_id,
        &AttemptReport {
          outbox_id: task.outbox_id,
          outcome: AttemptOutcome::Retryable,
          host_id: 1,
          fence_token: 1,
          smtp_code: Some(451),
          err_code: 451,
          now_ms: 1_050,
          mx_host: Some("mx1.dest.example".to_owned()),
          src_ip: None,
        },
        "4.3.0 temporary error",
      )
      .await
      .expect("complete1");
    assert_eq!(retry_ok.record.state, OUTBOX_PENDING);
    assert_eq!(retry_ok.record.fence_token, 2);
    assert_eq!(retry_ok.record.last_mx_host, "mx1.dest.example");
    assert_eq!(sched.shaper().active_cnt("mx1.dest.example"), 0);
    assert_eq!(
      plane
        .scan_future_outbox_ids(tenant_id, task.shard_bucket, 1_050, 16)
        .await
        .expect("future index updated on retryable backoff"),
      vec![task.outbox_id]
    );

    // 3. Transfer -> atomic fence_token=3, owner=2, and index made due immediately.
    let xfer_ok = sched
      .transfer_to_host(&plane, tenant_id, task.outbox_id, 2, 1_100)
      .await
      .expect("transfer ok");
    assert_eq!(xfer_ok.fence_token, 3);
    assert_eq!(xfer_ok.lease_owner_host_id, 2);

    // Host 2 claims attempt 2 (max_retry=2) -> fence_token=4, then lets lease expire at 1_600.
    let mut sched2 = MailOutboxScheduler::new(SchedulerCfg {
      shard_bucket: task.shard_bucket,
      host_id: 2,
      lease_ms: 500,
      max_retry: 2,
      base_backoff_ms: 100,
      max_backoff_ms: 1_000,
    });
    sched2.notify_due(1_100);
    let claimed2 = sched2
      .tick_fenced(&plane, tenant_id, 1_100)
      .await
      .expect("claim2");
    assert_eq!(claimed2.len(), 1);
    assert_eq!(claimed2[0].fence_token, 4);
    assert_eq!(claimed2[0].record.attempt_cnt, 2);

    // 4. Dead-letter when expired lease hits max_retry=2 -> atomic OUTBOX_FAILED with fence_token=5.
    sched2.notify_due(1_600);
    let dead_tick = sched2
      .tick_fenced(&plane, tenant_id, 1_600)
      .await
      .expect("dead-letter ok");
    assert!(dead_tick.is_empty());
    let dead = plane
      .get_outbox(tenant_id, task.outbox_id)
      .await
      .expect("get dead")
      .expect("exists");
    assert_eq!(dead.state, OUTBOX_FAILED);
    assert_eq!(dead.fence_token, 5);
    assert_eq!(dead.next_attempt_ms, u64::MAX);
    assert!(
      plane
        .scan_due_outbox_ids(tenant_id, task.shard_bucket, u64::MAX - 1, 16)
        .await
        .expect("no due after dead-letter")
        .is_empty()
    );
    assert!(
      plane
        .scan_future_outbox_ids(tenant_id, task.shard_bucket, 0, 16)
        .await
        .expect("no future after dead-letter")
        .is_empty()
    );

    // Full raw KV scan confirms zero mr:outbox:fence keys persisted.
    let all_kv = store
      .scan(
        &KeyRange::forward(Vec::new(), Vec::new(), usize::MAX),
        None,
        None,
      )
      .await
      .expect("raw kv scan");
    assert!(
      all_kv
        .iter()
        .all(|pair| !pair.key.starts_with(FENCE_PREFIX)),
      "found forbidden mr:outbox:fence key in raw KV store"
    );
  }));
}

#[test]
fn rv28_04_interleaved_transfer_and_delivery_rejects_stale_host_and_blocks_put_outbox_bypass() {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let plane = MailPlane::new(store.clone(), MemObjStore::new()).expect("plane");
    let root = TenantId::ROOT;
    let tenant_id = tenant(2);
    let pool = plane
      .create_ip_pool(root, "default", true, true, 1)
      .await
      .expect("pool");
    let (domain, _) = plane
      .create_domain(tenant_id, "example.com", 1, pool.pool_id, 1)
      .await
      .expect("domain");
    let rcpt = vec![String::from("u@interleave.example")];
    let task = plane
      .create_outbox(&make_outbox(
        domain.domain_id,
        "interleave.example",
        &rcpt,
        2_000,
      ))
      .await
      .expect("create outbox");

    let mut sched_a = MailOutboxScheduler::new(SchedulerCfg {
      shard_bucket: task.shard_bucket,
      host_id: 1,
      lease_ms: 500,
      max_retry: 5,
      base_backoff_ms: 100,
      max_backoff_ms: 1_000,
    });
    let mut sched_b = MailOutboxScheduler::new(SchedulerCfg {
      shard_bucket: task.shard_bucket,
      host_id: 2,
      lease_ms: 500,
      max_retry: 5,
      base_backoff_ms: 100,
      max_backoff_ms: 1_000,
    });

    // Host A claims fence_token=1 and stalls.
    sched_a.notify_due(2_000);
    let claim_a = sched_a
      .tick_fenced(&plane, tenant_id, 2_000)
      .await
      .expect("host A claim");
    assert_eq!(claim_a.len(), 1);
    let stale_fence = claim_a[0].fence_token;
    assert_eq!(stale_fence, 1);

    // Calling put_outbox on a leased/fenced row must be rejected with Conflict!
    let mut bypass_leased = claim_a[0].record.clone();
    bypass_leased.state = OUTBOX_PENDING;
    assert!(matches!(
      plane.put_outbox(tenant_id, &bypass_leased).await,
      Err(CoreErr::Conflict)
    ));
    let mut forged_zero = bypass_leased.clone();
    forged_zero.fence_token = 0;
    assert!(matches!(
      plane.put_outbox(tenant_id, &forged_zero).await,
      Err(CoreErr::Conflict)
    ));

    // While Host A is stalled, transfer_to_host moves task to Host B (fence_token=2).
    let transferred = sched_b
      .transfer_to_host(&plane, tenant_id, task.outbox_id, 2, 2_050)
      .await
      .expect("transfer to host B");
    assert_eq!(transferred.fence_token, 2);

    // Host B claims (fence_token=3) and completes delivery (fence_token=4, OUTBOX_DELIVERED).
    sched_b.notify_due(2_050);
    let claim_b = sched_b
      .tick_fenced(&plane, tenant_id, 2_050)
      .await
      .expect("host B claim");
    assert_eq!(claim_b.len(), 1);
    assert_eq!(claim_b[0].fence_token, 3);
    let delivered = sched_b
      .complete_attempt(
        &plane,
        tenant_id,
        &AttemptReport {
          outbox_id: task.outbox_id,
          outcome: AttemptOutcome::Delivered,
          host_id: 2,
          fence_token: claim_b[0].fence_token,
          smtp_code: Some(250),
          err_code: 0,
          now_ms: 2_080,
          mx_host: Some("mx.interleave.example".to_owned()),
          src_ip: None,
        },
      )
      .await
      .expect("host B delivered");
    assert_eq!(delivered.state, OUTBOX_DELIVERED);
    assert_eq!(delivered.fence_token, 4);

    // Host A wakes up and attempts stale completion (Retryable or Delivered): atomically rejected!
    let stale_res = sched_a
      .complete_attempt(
        &plane,
        tenant_id,
        &AttemptReport {
          outbox_id: task.outbox_id,
          outcome: AttemptOutcome::Retryable,
          host_id: 1,
          fence_token: stale_fence,
          smtp_code: Some(451),
          err_code: 451,
          now_ms: 2_100,
          mx_host: Some("mx-old.interleave.example".to_owned()),
          src_ip: None,
        },
      )
      .await;
    assert!(matches!(stale_res, Err(RouteErr::StaleLease)));

    // Calling put_outbox on terminal OUTBOX_DELIVERED row must also be rejected!
    let mut revert_terminal = delivered.clone();
    revert_terminal.state = OUTBOX_PENDING;
    revert_terminal.fence_token = 0;
    assert!(matches!(
      plane.put_outbox(tenant_id, &revert_terminal).await,
      Err(CoreErr::Conflict)
    ));

    // Authoritative OutboxRecord remains OUTBOX_DELIVERED at fence_token=4.
    let final_row = plane
      .get_outbox(tenant_id, task.outbox_id)
      .await
      .expect("get final")
      .expect("exists");
    assert_eq!(final_row.state, OUTBOX_DELIVERED);
    assert_eq!(final_row.fence_token, 4);
    assert_eq!(final_row.last_host_id, Some(2));
    assert_eq!(final_row.last_mx_host, "mx.interleave.example");
  }));
}

#[test]
fn rv28_04_provider_shaper_bounded_under_10000_generic_domains() {
  let mut shaper = ProviderShaper::new();
  assert_eq!(shaper.max_buckets(), 4096);

  // Preserve custom rule and provider rollups alongside 10,000 generic MX domains.
  shaper.set_rule(
    "gmail.com",
    ProviderRule {
      max_concurrent: 7,
      ..ProviderRule::for_provider(ProviderKind::Gmail)
    },
  );

  // Pass 1: 10,000 distinct generic domains acquire and complete.
  for i in 0..10_000_u32 {
    let domain = format!("mx-{i:05}.generic-isp.example");
    shaper
      .try_acquire(&domain, 1_000 + u64::from(i))
      .expect("acquire");
    shaper.record_outcome(&domain, true, false, 1_001 + u64::from(i));
    assert!(
      shaper.bucket_cnt() <= shaper.max_buckets(),
      "bucket count {} exceeded bound {}",
      shaper.bucket_cnt(),
      shaper.max_buckets()
    );
  }
  assert_eq!(shaper.bucket_cnt(), 4096);
  assert_eq!(
    shaper.effective_rule("aspmx.l.google.com").max_concurrent,
    7
  );

  // Pass 2: 10,000 distinct generic domains acquire WITHOUT releasing -> cap still holds strictly!
  let mut active_only = ProviderShaper::with_limits(512, 60_000);
  for i in 0..10_000_u32 {
    let domain = format!("hot-{i:05}.generic-isp.example");
    active_only
      .try_acquire(&domain, 50_000 + u64::from(i))
      .expect("acquire hot");
    assert!(active_only.bucket_cnt() <= 512);
  }
  assert_eq!(active_only.bucket_cnt(), 512);

  // Idle expiry eviction reclaims stale inactive entries while retaining active ones.
  let mut ttl_shaper = ProviderShaper::with_limits(128, 5_000);
  ttl_shaper.try_acquire("idle.example", 1_000).expect("idle");
  ttl_shaper.record_outcome("idle.example", true, false, 1_100);
  ttl_shaper.try_acquire("busy.example", 1_200).expect("busy");
  let evicted = ttl_shaper.evict_expired(7_000);
  assert_eq!(evicted, 1);
  assert_eq!(ttl_shaper.bucket_cnt(), 1);
  assert_eq!(ttl_shaper.active_cnt("busy.example"), 1);
}

#[test]
fn gv4_42_shaper_custom_rule_and_capacity_boundary_eviction() {
  let mut shaper = ProviderShaper::with_limits(2, 60_000);
  assert_eq!(shaper.insert_failure_cnt(), 0);
  let custom = ProviderRule {
    max_concurrent: 1,
    connect_per_min: 5,
    send_per_min: 5,
    ..ProviderRule::for_provider(ProviderKind::Generic)
  };

  // Writing a custom rule before any bucket exists must not materialize a bucket.
  shaper.set_rule("rule-only.example", custom);
  assert_eq!(shaper.bucket_cnt(), 0);
  assert_eq!(shaper.effective_rule("rule-only.example"), custom);
  assert_eq!(shaper.active_cnt("rule-only.example"), 0);

  // First acquisition materializes a bucket carrying the custom rule and real counts.
  shaper
    .try_acquire("rule-only.example", 1_000)
    .expect("acquire custom rule slot");
  assert_eq!(shaper.bucket_cnt(), 1);
  assert_eq!(shaper.active_cnt("rule-only.example"), 1);
  let hold = shaper
    .try_acquire("rule-only.example", 1_001)
    .expect_err("custom concurrency limit");
  assert_eq!(hold.ready_at_ms, 2_001);

  // Updating a custom rule refreshes the existing bucket without discarding active counts.
  shaper.set_rule(
    "rule-only.example",
    ProviderRule {
      max_concurrent: 2,
      ..custom
    },
  );
  assert_eq!(shaper.active_cnt("rule-only.example"), 1);
  shaper
    .try_acquire("rule-only.example", 1_002)
    .expect("second slot after refresh");
  assert_eq!(shaper.active_cnt("rule-only.example"), 2);
  shaper.record_outcome("rule-only.example", true, false, 1_003);
  assert_eq!(shaper.active_cnt("rule-only.example"), 1);
  shaper.release("rule-only.example");
  assert_eq!(shaper.active_cnt("rule-only.example"), 0);

  // Capacity pressure evicts buckets but preserves custom rule lookup and bounded size.
  for i in 0..16_u32 {
    let domain = format!("cap-{i:02}.example");
    shaper
      .try_acquire(&domain, 2_000 + u64::from(i))
      .expect("acquire");
    shaper.record_outcome(&domain, true, false, 2_500 + u64::from(i));
    assert!(shaper.bucket_cnt() <= shaper.max_buckets());
  }
  assert_eq!(shaper.bucket_cnt(), 2);
  assert_eq!(shaper.effective_rule("rule-only.example").max_concurrent, 2);
  assert_eq!(shaper.effective_rule("rule-only.example").send_per_min, 5);

  // Reacquiring after eviction rebuilds the bucket with the persisted custom rule.
  shaper
    .try_acquire("rule-only.example", 3_000)
    .expect("reacquire after eviction");
  assert_eq!(shaper.active_cnt("rule-only.example"), 1);
  assert_eq!(shaper.effective_rule("rule-only.example").send_per_min, 5);
  assert_eq!(shaper.insert_failure_cnt(), 0);
}
