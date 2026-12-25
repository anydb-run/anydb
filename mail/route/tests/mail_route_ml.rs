//! Acceptance tests for ML17 (CAS fencing, bounded due-window scan, max_retry,
//! owner-targeted transfer), ML24 (MX rollup shaping & jittered backoff),
//! and ML25 (bounce classifier, weighted router, IPv6 warm-up & lease feedback).

use core::{
  future::Future,
  hint::spin_loop,
  task::{Context, Poll, Waker},
};

use anydb_mail_core::{
  MailPlane, OUTBOX_DELIVERED, OUTBOX_FAILED, OUTBOX_LEASED, OUTBOX_PENDING, ObjBlobRef, OutboxReq,
  V6_COOLDOWN, V6_RETIRED,
};
use anydb_mail_route::{
  AttemptOutcome, AttemptReport, BounceAction, BounceClass, MailIpConfig, MailOutboxScheduler,
  ProviderKind, ProviderRule, SchedulerCfg, SourceChoice, SourceOutcome, SourceOutcomeAction,
  SourceReq, SourceRouter, apply_ip_config, classify_bounce, complete_recovery, ensure_v6_lease,
  jittered_backoff_ms, parse_enhanced_code, rollup_provider, warmup_daily_cap,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_type::TenantId;
use v6pool::Prefix64;

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = core::pin::pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

fn race_two<F1, F2, T1, T2>(store: &MemKvStore, f1: F1, f2: F2) -> (T1, T2)
where
  F1: Future<Output = T1>,
  F2: Future<Output = T2>,
{
  let mut f1 = core::pin::pin!(f1);
  let mut f2 = core::pin::pin!(f2);
  let mut cx = Context::from_waker(Waker::noop());
  let mut out1: Option<T1> = None;
  let mut out2: Option<T2> = None;
  while out1.is_none() || out2.is_none() {
    if out1.is_none() {
      store.grant_yield_call();
      if let Poll::Ready(v) = f1.as_mut().poll(&mut cx) {
        out1 = Some(v);
      }
    }
    if out2.is_none() {
      store.grant_yield_call();
      if let Poll::Ready(v) = f2.as_mut().poll(&mut cx) {
        out2 = Some(v);
      }
    }
    spin_loop();
  }
  (out1.expect("f1 ready"), out2.expect("f2 ready"))
}

fn tenant(raw: u64) -> TenantId {
  TenantId::new(raw).expect("non-zero tenant")
}

fn make_outbox(domain_id: u64, rcpt_domain: &'static str, now_ms: u64) -> OutboxReq<'static> {
  OutboxReq {
    tenant_id: tenant(2),
    domain_id,
    account_id: None,
    message_id: 1,
    envelope_from: "sender@example.com",
    rcpt_domain,
    rcpt_to_li: &[],
    raw_blob_ref: ObjBlobRef::default(),
    trace_id: 1,
    hop_depth: 0,
    now_ms,
  }
}

fn host_cfg(host: &str, weight: u16, prefix_last: u8, ipv4_last: u8) -> MailIpConfig {
  MailIpConfig {
    host_name: host.to_owned(),
    weight,
    warmup_started_ms: None,
    pool_li: vec!["default".to_owned()],
    ipv4_li: vec![[198, 51, 100, ipv4_last]],
    ipv6_prefix_li: vec![anydb_mail_route::Ipv6PrefixCfg {
      prefix: [0x20, 0x01, 0x0d, 0xb8, 0x00, 0x00, 0x00, prefix_last],
      prefix_len: 64,
      iface: "eth0".to_owned(),
      ip6_arpa_delegated: true,
      enable_ndppd: false,
    }],
  }
}

#[test]
fn ml17_cas_fence_prevents_concurrent_double_claim_and_stale_completion() {
  block_on(async {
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
    let task = plane
      .create_outbox(&make_outbox(domain.domain_id, "custom.example", 1_000))
      .await
      .expect("outbox");

    let mut sched1 = MailOutboxScheduler::new(SchedulerCfg {
      shard_bucket: task.shard_bucket,
      host_id: 1,
      lease_ms: 500,
      max_retry: 5,
      base_backoff_ms: 100,
      max_backoff_ms: 1_000,
    });
    let mut sched2 = MailOutboxScheduler::new(SchedulerCfg {
      shard_bucket: task.shard_bucket,
      host_id: 2,
      lease_ms: 500,
      max_retry: 5,
      base_backoff_ms: 100,
      max_backoff_ms: 1_000,
    });

    sched1.notify_due(1_000);
    sched2.notify_due(1_000);

    // Interleave both schedulers step-by-step across KV yields to verify CAS fence exclusivity.
    store.set_yield_each_call(true);
    let (res1, res2) = race_two(
      &store,
      sched1.tick_fenced(&plane, tenant_id, 1_000),
      sched2.tick_fenced(&plane, tenant_id, 1_000),
    );
    store.set_yield_each_call(false);

    let claimed1 = res1.expect("sched1 tick");
    let claimed2 = res2.expect("sched2 tick");
    assert_eq!(claimed1.len() + claimed2.len(), 1);

    let (first_owner, fence1, winner_sched, loser_sched) = if !claimed1.is_empty() {
      (1_u64, claimed1[0].fence_token, &mut sched1, &mut sched2)
    } else {
      (2_u64, claimed2[0].fence_token, &mut sched2, &mut sched1)
    };
    let loser_host = 3 - first_owner;
    assert_eq!(fence1, 1);

    // Simulate lease expiry so the peer legitimately reclaims the expired lease with a higher fence.
    loser_sched.notify_due(1_500);
    let reclaimed = loser_sched
      .tick_fenced(&plane, tenant_id, 1_500)
      .await
      .expect("peer reclaim");
    assert_eq!(reclaimed.len(), 1);
    assert_eq!(reclaimed[0].record.lease_owner_host_id, loser_host);
    assert_eq!(reclaimed[0].record.attempt_cnt, 2);
    assert!(reclaimed[0].fence_token > fence1);

    // First holder waking up late with its stale fence must be rejected without mutating the lease.
    let stale_err = winner_sched
      .complete_attempt(
        &plane,
        tenant_id,
        &AttemptReport {
          outbox_id: task.outbox_id,
          outcome: AttemptOutcome::Retryable,
          host_id: first_owner,
          fence_token: fence1,
          smtp_code: Some(451),
          err_code: 451,
          now_ms: 1_550,
          mx_host: None,
          src_ip: None,
        },
      )
      .await
      .expect_err("stale completion rejected");
    assert!(matches!(stale_err, anydb_mail_route::Error::StaleLease));

    let current = plane
      .get_outbox(tenant_id, task.outbox_id)
      .await
      .expect("get")
      .expect("exists");
    assert_eq!(current.state, OUTBOX_LEASED);
    assert_eq!(current.lease_owner_host_id, loser_host);

    let done = loser_sched
      .complete_attempt(
        &plane,
        tenant_id,
        &AttemptReport {
          outbox_id: task.outbox_id,
          outcome: AttemptOutcome::Delivered,
          host_id: loser_host,
          fence_token: reclaimed[0].fence_token,
          smtp_code: Some(250),
          err_code: 0,
          now_ms: 1_600,
          mx_host: None,
          src_ip: None,
        },
      )
      .await
      .expect("reclaimer complete");
    assert_eq!(done.state, OUTBOX_DELIVERED);
  });
}

#[test]
fn ml17_ordered_due_window_scan_avoids_full_table_scan_and_caps_max_retry() {
  block_on(async {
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

    let due = plane
      .create_outbox(&make_outbox(domain.domain_id, "custom.example", 1_000))
      .await
      .expect("due");
    for i in 0..40_u64 {
      let mut fut = plane
        .create_outbox(&make_outbox(
          domain.domain_id,
          "custom.example",
          50_000 + i * 100,
        ))
        .await
        .expect("future outbox");
      fut.shard_bucket = due.shard_bucket;
      plane.put_outbox(tenant_id, &fut).await.expect("put fut");
    }
    for _ in 0..5 {
      let mut term = plane
        .create_outbox(&make_outbox(domain.domain_id, "custom.example", 90_000))
        .await
        .expect("term");
      term.shard_bucket = due.shard_bucket;
      term.state = OUTBOX_DELIVERED;
      term.next_attempt_ms = u64::MAX;
      plane.put_outbox(tenant_id, &term).await.expect("put term");
    }

    let mut sched = MailOutboxScheduler::new(SchedulerCfg {
      shard_bucket: due.shard_bucket,
      host_id: 3,
      lease_ms: 200,
      max_retry: 2,
      base_backoff_ms: 100,
      max_backoff_ms: 1_000,
    });
    sched.notify_due(1_000);
    let prior_scans = store.scan_limit_li().len();

    let claimed = sched
      .tick_fenced(&plane, tenant_id, 1_000)
      .await
      .expect("tick");
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].record.outbox_id, due.outbox_id);

    // Bounded due scan + next-wake probe must replace unbounded `list_outbox` full-table scans.
    let new_scan_limits = &store.scan_limit_li()[prior_scans..];
    assert_eq!(new_scan_limits, &[256, 32]);
    assert_eq!(sched.next_wake_ms(), Some(1_200));

    // Exhaust attempt_cnt to max_retry (2) via lease expiry, then verify hard cap dead-lettering.
    sched.notify_due(1_200);
    let reclaim = sched
      .tick_fenced(&plane, tenant_id, 1_200)
      .await
      .expect("reclaim attempt 2");
    assert_eq!(reclaim.len(), 1);
    assert_eq!(reclaim[0].record.attempt_cnt, 2);

    // At 1_400 lease expires with attempt_cnt == max_retry -> automatic OUTBOX_FAILED dead-letter.
    sched.notify_due(1_400);
    let after_cap = sched
      .tick_fenced(&plane, tenant_id, 1_400)
      .await
      .expect("dead-letter tick");
    assert!(after_cap.is_empty());

    let dead = plane
      .get_outbox(tenant_id, due.outbox_id)
      .await
      .expect("get dead")
      .expect("exists");
    assert_eq!(dead.state, OUTBOX_FAILED);
    assert_eq!(dead.attempt_cnt, 2);
    assert_eq!(dead.next_attempt_ms, u64::MAX);
  });
}

#[test]
fn ml17_transfer_to_host_enforces_target_owner_and_advances_fence() {
  block_on(async {
    let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new()).expect("plane");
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
    let task = plane
      .create_outbox(&make_outbox(domain.domain_id, "custom.example", 2_000))
      .await
      .expect("outbox");

    let cfg = SchedulerCfg {
      shard_bucket: task.shard_bucket,
      host_id: 7,
      lease_ms: 500,
      max_retry: 5,
      base_backoff_ms: 100,
      max_backoff_ms: 1_000,
    };
    let mut sched7 = MailOutboxScheduler::new(cfg);
    let mut sched8 = MailOutboxScheduler::new(SchedulerCfg { host_id: 8, ..cfg });
    let mut sched9 = MailOutboxScheduler::new(SchedulerCfg { host_id: 9, ..cfg });

    sched7.notify_due(2_000);
    let claim7 = sched7
      .tick_fenced(&plane, tenant_id, 2_000)
      .await
      .expect("claim7");
    assert_eq!(claim7.len(), 1);
    let old_fence = claim7[0].fence_token;

    assert!(matches!(
      sched7
        .transfer_to_host(&plane, tenant_id, task.outbox_id, 0, 2_100)
        .await,
      Err(anydb_mail_route::Error::InvalidArgument(_))
    ));

    let moved = sched7
      .transfer_to_host(&plane, tenant_id, task.outbox_id, 8, 2_100)
      .await
      .expect("transfer to 8");
    assert_eq!(moved.state, OUTBOX_PENDING);
    assert_eq!(moved.lease_owner_host_id, 8);
    assert_eq!(moved.next_attempt_ms, 2_100);

    // Non-target hosts 7 and 9 cannot steal the transferred record.
    sched7.notify_due(2_100);
    sched9.notify_due(2_100);
    assert!(
      sched7
        .tick_fenced(&plane, tenant_id, 2_100)
        .await
        .expect("host7 skipped")
        .is_empty()
    );
    assert!(
      sched9
        .tick_fenced(&plane, tenant_id, 2_100)
        .await
        .expect("host9 skipped")
        .is_empty()
    );

    // Pre-transfer fence from host 7 is stale.
    let stale = sched7
      .complete_attempt(
        &plane,
        tenant_id,
        &AttemptReport {
          outbox_id: task.outbox_id,
          outcome: AttemptOutcome::Delivered,
          host_id: 7,
          fence_token: old_fence,
          smtp_code: Some(250),
          err_code: 0,
          now_ms: 2_105,
          mx_host: None,
          src_ip: None,
        },
      )
      .await
      .expect_err("old fence invalid");
    assert!(matches!(stale, anydb_mail_route::Error::StaleLease));

    // Only host 8 claims and completes the transferred task.
    sched8.notify_due(2_100);
    let claim8 = sched8
      .tick_fenced(&plane, tenant_id, 2_100)
      .await
      .expect("host8 claim");
    assert_eq!(claim8.len(), 1);
    assert!(claim8[0].fence_token > old_fence);
    assert_eq!(claim8[0].record.lease_owner_host_id, 8);
    let done = sched8
      .complete_attempt(
        &plane,
        tenant_id,
        &AttemptReport {
          outbox_id: task.outbox_id,
          outcome: AttemptOutcome::Delivered,
          host_id: 8,
          fence_token: claim8[0].fence_token,
          smtp_code: Some(250),
          err_code: 0,
          now_ms: 2_120,
          mx_host: None,
          src_ip: None,
        },
      )
      .await
      .expect("host8 complete");
    assert_eq!(done.state, OUTBOX_DELIVERED);
    assert!(matches!(
      sched8
        .transfer_to_host(&plane, tenant_id, task.outbox_id, 7, 2_200)
        .await,
      Err(anydb_mail_route::Error::StaleLease)
    ));
  });
}

#[test]
fn ml24_provider_mx_rollup_shaping_throttle_suspension_and_jitter() {
  assert_eq!(
    rollup_provider("gmail.com"),
    ("provider:gmail".to_owned(), ProviderKind::Gmail)
  );
  assert_eq!(
    rollup_provider("alt1.gmail-smtp-in.l.google.com"),
    ("provider:gmail".to_owned(), ProviderKind::Gmail)
  );
  assert_eq!(
    rollup_provider("aspmx.l.google.com"),
    ("provider:gmail".to_owned(), ProviderKind::Gmail)
  );
  assert_eq!(
    rollup_provider("contoso-com.mail.protection.outlook.com"),
    ("provider:outlook".to_owned(), ProviderKind::Outlook)
  );
  assert_eq!(
    rollup_provider("hotmail.com"),
    ("provider:outlook".to_owned(), ProviderKind::Outlook)
  );
  assert_eq!(
    rollup_provider("mta6.am0.yahoodns.net"),
    ("provider:yahoo".to_owned(), ProviderKind::Yahoo)
  );
  assert_eq!(
    rollup_provider("mx3.qq.com"),
    ("provider:qq".to_owned(), ProviderKind::Qq)
  );
  assert_eq!(
    rollup_provider("163mx01.mxmail.netease.com"),
    ("provider:163".to_owned(), ProviderKind::NetEase163)
  );
  assert_eq!(
    rollup_provider("MX1.Custom-ISP.example."),
    (
      "mx:mx1.custom-isp.example".to_owned(),
      ProviderKind::Generic
    )
  );

  // Jittered backoff stays within [exp/2, exp] and produces distinct spread across seeds.
  let mut delay_li = Vec::new();
  for seed in 1_u64..=32 {
    let delay = jittered_backoff_ms(1_000, 60_000, 2, seed);
    assert!(
      (1_000..=2_000).contains(&delay),
      "jittered delay {delay} outside [1000, 2000]"
    );
    delay_li.push(delay);
  }
  delay_li.sort_unstable();
  delay_li.dedup();
  assert!(delay_li.len() >= 8);

  block_on(async {
    let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new()).expect("plane");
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

    let mut t1 = plane
      .create_outbox(&make_outbox(domain.domain_id, "gmail.com", 10_000))
      .await
      .expect("t1");
    t1.last_mx_host = "alt1.gmail-smtp-in.l.google.com".to_owned();
    plane.put_outbox(tenant_id, &t1).await.expect("put t1");

    let mut t2 = plane
      .create_outbox(&make_outbox(domain.domain_id, "googlemail.com", 10_000))
      .await
      .expect("t2");
    t2.shard_bucket = t1.shard_bucket;
    t2.last_mx_host = "aspmx.l.google.com".to_owned();
    plane.put_outbox(tenant_id, &t2).await.expect("put t2");

    let mut t3 = plane
      .create_outbox(&make_outbox(domain.domain_id, "gmail.com", 10_000))
      .await
      .expect("t3");
    t3.shard_bucket = t1.shard_bucket;
    plane.put_outbox(tenant_id, &t3).await.expect("put t3");

    let mut sched = MailOutboxScheduler::new(SchedulerCfg {
      shard_bucket: t1.shard_bucket,
      host_id: 4,
      lease_ms: 2_000,
      max_retry: 5,
      base_backoff_ms: 200,
      max_backoff_ms: 10_000,
    });
    sched.shaper_mut().set_rule(
      "gmail.com",
      ProviderRule {
        max_concurrent: 2,
        connect_per_min: 20,
        send_per_min: 20,
        require_tls: true,
        suspend_streak_limit: 2,
        suspend_ms: 5_000,
        ..ProviderRule::for_provider(ProviderKind::Gmail)
      },
    );
    sched.notify_due(10_000);

    let claimed = sched
      .tick_fenced(&plane, tenant_id, 10_000)
      .await
      .expect("shaped claim");
    assert_eq!(claimed.len(), 2);
    assert_eq!(sched.shaper().active_cnt("aspmx.l.google.com"), 2);

    // Consecutive 421 rate limits tighten concurrency and trigger bucket suspension window.
    let c0 = sched
      .complete_attempt_with_diag(
        &plane,
        tenant_id,
        &AttemptReport {
          outbox_id: claimed[0].record.outbox_id,
          outcome: AttemptOutcome::Retryable,
          host_id: 4,
          fence_token: claimed[0].fence_token,
          smtp_code: Some(421),
          err_code: 421,
          now_ms: 10_100,
          mx_host: None,
          src_ip: None,
        },
        "4.7.0 rate limited",
      )
      .await
      .expect("throttle 1");
    assert!(c0.bounce.expect("verdict").is_throttle);

    let c1 = sched
      .complete_attempt_with_diag(
        &plane,
        tenant_id,
        &AttemptReport {
          outbox_id: claimed[1].record.outbox_id,
          outcome: AttemptOutcome::Retryable,
          host_id: 4,
          fence_token: claimed[1].fence_token,
          smtp_code: Some(421),
          err_code: 421,
          now_ms: 10_200,
          mx_host: None,
          src_ip: None,
        },
        "4.7.0 try again later",
      )
      .await
      .expect("throttle 2");
    assert!(c1.record.next_attempt_ms >= 15_200);
    assert_eq!(sched.shaper().suspended_until_ms("gmail.com"), 15_200);
    assert_eq!(sched.shaper().effective_rule("gmail.com").max_concurrent, 1);

    // Remaining task t3 cannot be claimed while Gmail bucket is suspended at 11_000.
    sched.notify_due(11_000);
    let held = sched
      .tick_fenced(&plane, tenant_id, 11_000)
      .await
      .expect("held during suspension");
    assert!(held.is_empty());

    // Once suspension window expires at 15_200, t3 is admitted under tightened concurrency (1).
    sched.notify_due(15_200);
    let resumed = sched
      .tick_fenced(&plane, tenant_id, 15_200)
      .await
      .expect("resumed after suspension");
    assert_eq!(resumed.len(), 1);
    assert_eq!(resumed[0].record.outbox_id, t3.outbox_id);
  });
}

#[test]
fn ml25_bounce_classifier_weighted_warmup_router_and_lease_feedback() {
  assert_eq!(
    parse_enhanced_code("550 5.7.25 Client host rejected"),
    Some((5, 7, 25))
  );
  assert_eq!(parse_enhanced_code("no enhanced code here"), None);

  let invalid = classify_bounce(Some(550), None, "5.1.1 The email account does not exist");
  assert_eq!(invalid.class, BounceClass::InvalidRecipient);
  assert_eq!(invalid.action, BounceAction::PermanentBounce);
  assert!(!invalid.should_retire_v6);

  let split = classify_bounce(Some(452), None, "4.5.3 Too many recipients");
  assert_eq!(split.class, BounceClass::TooManyRecipients);
  assert_eq!(split.action, BounceAction::SplitRecipients);

  let rdns = classify_bounce(
    Some(421),
    Some("4.7.25"),
    "Client host rejected: cannot find your reverse hostname PTR",
  );
  assert_eq!(rdns.class, BounceClass::RdnsRejected);
  assert_eq!(rdns.action, BounceAction::SwitchSource);
  assert!(rdns.should_retire_v6);

  let rate = classify_bounce(Some(421), None, "4.7.0 Our system detected unusual rate");
  assert_eq!(rate.class, BounceClass::RateLimited);
  assert!(rate.is_throttle);
  assert!(rate.should_cooldown_v6);
  assert!(!rate.should_retire_v6);

  let spam = classify_bounce(Some(554), None, "5.7.1 blocked by DNSBL policy");
  assert_eq!(spam.class, BounceClass::IpReputation);
  assert!(spam.should_retire_v6);

  assert_eq!(
    classify_bounce(Some(552), None, "5.2.2 Over quota mailbox full").class,
    BounceClass::MailboxFull
  );
  assert_eq!(
    classify_bounce(Some(451), None, "TLS handshake failed STARTTLS required").class,
    BounceClass::TlsError
  );
  assert_eq!(
    classify_bounce(Some(450), None, "Host or domain name not found NXDOMAIN").class,
    BounceClass::DnsFailure
  );

  assert_eq!(warmup_daily_cap(0), 100);
  assert_eq!(warmup_daily_cap(1), 250);
  assert_eq!(warmup_daily_cap(5), 10_000);
  assert_eq!(warmup_daily_cap(6), u64::MAX);

  block_on(async {
    let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new()).expect("plane");
    let root = TenantId::ROOT;
    let tenant_id = tenant(2);

    apply_ip_config(&plane, root, 1, &host_cfg("h1", 100, 1, 10), 1)
      .await
      .expect("h1");
    apply_ip_config(&plane, root, 2, &host_cfg("h2", 300, 2, 11), 1)
      .await
      .expect("h2");
    complete_recovery(&plane, root, 1, true, true, 2)
      .await
      .expect("h1 online");
    complete_recovery(&plane, root, 2, true, true, 2)
      .await
      .expect("h2 online");

    let pool = plane
      .ip_pool_by_name(root, "default")
      .await
      .expect("pool lookup")
      .expect("pool");
    let (domain, _) = plane
      .create_domain(tenant_id, "example.com", 1, pool.pool_id, 2)
      .await
      .expect("domain");

    // Verify SplitRecipients turns a 5.5.3 failure into Retryable re-queue in the scheduler.
    let split_task = plane
      .create_outbox(&make_outbox(domain.domain_id, "custom.example", 5_000))
      .await
      .expect("split task");
    let mut sched = MailOutboxScheduler::new(SchedulerCfg {
      shard_bucket: split_task.shard_bucket,
      host_id: 1,
      lease_ms: 500,
      max_retry: 4,
      base_backoff_ms: 100,
      max_backoff_ms: 1_000,
    });
    sched.notify_due(5_000);
    let split_claim = sched
      .tick_fenced(&plane, tenant_id, 5_000)
      .await
      .expect("claim split");
    let split_done = sched
      .complete_attempt_with_diag(
        &plane,
        tenant_id,
        &AttemptReport {
          outbox_id: split_task.outbox_id,
          outcome: AttemptOutcome::Permanent,
          host_id: 1,
          fence_token: split_claim[0].fence_token,
          smtp_code: Some(553),
          err_code: 553,
          now_ms: 5_010,
          mx_host: None,
          src_ip: None,
        },
        "5.5.3 too many recipients",
      )
      .await
      .expect("split completion");
    assert_eq!(split_done.record.state, OUTBOX_PENDING);
    assert_eq!(
      split_done.bounce.expect("verdict").action,
      BounceAction::SplitRecipients
    );

    // Weighted WRR source selection across 40 requests distributes 1:3 between weights 100 and 300.
    let mut router = SourceRouter::new();
    let req_day0 = SourceReq {
      tenant_id,
      root,
      domain_id: domain.domain_id,
      preferred_host_id: None,
      target_only_v4: false,
      now_ms: 10_000,
    };
    let mut h1_cnt = 0_u32;
    let mut h2_cnt = 0_u32;
    for _ in 0..40 {
      match router.select_source(&plane, &req_day0).await.expect("pick") {
        SourceChoice::PeerV6 { host_id: 1, .. } | SourceChoice::LocalV6 { host_id: 1, .. } => {
          h1_cnt += 1;
        }
        SourceChoice::PeerV6 { host_id: 2, .. } | SourceChoice::LocalV6 { host_id: 2, .. } => {
          h2_cnt += 1;
        }
        other => panic!("unexpected source choice {other:?}"),
      }
    }
    assert_eq!(h1_cnt, 10);
    assert_eq!(h2_cnt, 30);

    // IPv6 warm-up daily cap: exhaust host 1's day-0 cap (100 sends) -> traffic shifts to host 2,
    // then advancing to day 1 unlocks host 1 again.
    router.register_warmup(1, 0);
    for _ in 0..100 {
      router.record_warmup_send(1, 10_000);
    }
    assert!(!router.allows_warmup(1, 10_000));
    let capped_pick = router
      .select_source(
        &plane,
        &SourceReq {
          preferred_host_id: Some(1),
          ..req_day0
        },
      )
      .await
      .expect("capped pick");
    assert!(matches!(
      capped_pick,
      SourceChoice::PeerV6 { host_id: 2, .. }
    ));

    let req_day1 = SourceReq {
      preferred_host_id: Some(1),
      now_ms: 86_400_000 + 10_000,
      ..req_day0
    };
    assert!(router.allows_warmup(1, req_day1.now_ms));
    let unlocked_pick = router
      .select_source(&plane, &req_day1)
      .await
      .expect("unlocked pick");
    assert!(matches!(
      unlocked_pick,
      SourceChoice::LocalV6 { host_id: 1, .. }
    ));

    // Outcome feedback: rate limit puts host 1 into V6_COOLDOWN; rDNS failure retires host 2 permanently.
    let cool_act = router
      .report_outcome(
        &plane,
        &req_day1,
        &unlocked_pick,
        SourceOutcome::FromBounce(rate),
      )
      .await
      .expect("cooldown outcome");
    assert_eq!(cool_act, SourceOutcomeAction::EnteredCooldown);
    assert_eq!(
      plane
        .get_v6_lease(tenant_id, domain.domain_id, 1)
        .await
        .expect("lease1")
        .expect("exists")
        .state,
      V6_COOLDOWN
    );

    let pick_h2 = router
      .select_source(&plane, &req_day1)
      .await
      .expect("pick h2");
    assert!(matches!(pick_h2, SourceChoice::PeerV6 { host_id: 2, .. }));

    let retire_act = router
      .report_outcome(&plane, &req_day1, &pick_h2, SourceOutcome::FromBounce(rdns))
      .await
      .expect("retire outcome");
    assert_eq!(retire_act, SourceOutcomeAction::Retired);

    let stayed_retired = ensure_v6_lease(
      &plane,
      tenant_id,
      domain.domain_id,
      2,
      Prefix64::from_octets([0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 2]),
      req_day1.now_ms + 1,
    )
    .await
    .expect("ensure does not resurrect");
    assert_eq!(stayed_retired.state, V6_RETIRED);

    // With host 1 in cooldown and host 2 retired, selection falls back cleanly to weighted IPv4.
    let v4_pick = router
      .select_source(
        &plane,
        &SourceReq {
          now_ms: req_day1.now_ms + 2,
          ..req_day1
        },
      )
      .await
      .expect("v4 fallback");
    assert!(matches!(
      v4_pick,
      SourceChoice::Ipv4 {
        host_id: 2,
        ipv4: [198, 51, 100, 11],
        ..
      } | SourceChoice::Ipv4 {
        host_id: 1,
        ipv4: [198, 51, 100, 10],
        ..
      }
    ));
  });
}

#[test]
fn ml23_attempt_report_persists_last_mx_host_and_src_ip() {
  use core::net::{IpAddr, Ipv4Addr, Ipv6Addr};

  block_on(async {
    let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new()).expect("plane");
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

    let task = plane
      .create_outbox(&make_outbox(domain.domain_id, "recipient.example", 20_000))
      .await
      .expect("create outbox");
    let mut sched = MailOutboxScheduler::new(SchedulerCfg {
      shard_bucket: task.shard_bucket,
      host_id: 3,
      lease_ms: 1_000,
      max_retry: 4,
      base_backoff_ms: 100,
      max_backoff_ms: 1_000,
    });
    sched.notify_due(20_000);

    // Attempt 1 over IPv6 temp-fails -> persists normalized last_mx_host and last_src_v6_raw.
    let claim1 = sched
      .tick_fenced(&plane, tenant_id, 20_000)
      .await
      .expect("claim1");
    assert_eq!(claim1.len(), 1);
    let v6_ip = Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 0x42);
    let r1 = AttemptReport {
      outbox_id: task.outbox_id,
      outcome: AttemptOutcome::Retryable,
      host_id: 3,
      fence_token: claim1[0].fence_token,
      smtp_code: Some(451),
      err_code: 451,
      now_ms: 20_050,
      mx_host: None,
      src_ip: None,
    }
    .with_mx_host("ALT1.GMAIL-SMTP-IN.L.GOOGLE.COM.")
    .with_src_ip(IpAddr::V6(v6_ip));
    let after1 = sched
      .complete_attempt(&plane, tenant_id, &r1)
      .await
      .expect("complete1");
    assert_eq!(after1.last_mx_host, "alt1.gmail-smtp-in.l.google.com");
    assert_eq!(after1.last_src_v6_raw, Some(v6_ip.octets().to_vec()));
    assert_eq!(after1.last_src_v4_raw, None);

    let reloaded1 = plane
      .get_outbox(tenant_id, task.outbox_id)
      .await
      .expect("get1")
      .expect("exists1");
    assert_eq!(reloaded1.last_mx_host, "alt1.gmail-smtp-in.l.google.com");
    assert_eq!(reloaded1.last_src_v6_raw, Some(v6_ip.octets().to_vec()));
    assert_eq!(reloaded1.last_src_v4_raw, None);

    // Attempt 2 falls back to IPv4 on backup MX -> replaces last_src_v4_raw and clears last_src_v6_raw.
    let claim2 = sched
      .tick_fenced(&plane, tenant_id, after1.next_attempt_ms)
      .await
      .expect("claim2");
    assert_eq!(claim2.len(), 1);
    let v4_ip = Ipv4Addr::new(198, 51, 100, 77);
    let r2 = AttemptReport {
      outbox_id: task.outbox_id,
      outcome: AttemptOutcome::Delivered,
      host_id: 3,
      fence_token: claim2[0].fence_token,
      smtp_code: Some(250),
      err_code: 0,
      now_ms: after1.next_attempt_ms + 10,
      mx_host: Some("alt2.gmail-smtp-in.l.google.com".to_owned()),
      src_ip: Some(IpAddr::V4(v4_ip)),
    };
    let after2 = sched
      .complete_attempt(&plane, tenant_id, &r2)
      .await
      .expect("complete2");
    assert_eq!(after2.last_mx_host, "alt2.gmail-smtp-in.l.google.com");
    assert_eq!(after2.last_src_v4_raw, Some(v4_ip.octets().to_vec()));
    assert_eq!(after2.last_src_v6_raw, None);

    let reloaded2 = plane
      .get_outbox(tenant_id, task.outbox_id)
      .await
      .expect("get2")
      .expect("exists2");
    assert_eq!(reloaded2.last_mx_host, "alt2.gmail-smtp-in.l.google.com");
    assert_eq!(reloaded2.last_src_v4_raw, Some(v4_ip.octets().to_vec()));
    assert_eq!(reloaded2.last_src_v6_raw, None);
  });
}

#[test]
fn ml25_persisted_warmup_and_switch_source_failover_dead_letter_batch() {
  use anydb_mail_route::parse_ip_config;

  let parsed = parse_ip_config(
    "host_name: warm-01\nweight: 100\nwarmup_started_ms: 1000\npool_li:\n  - default\nipv4_li:\n  - 198.51.100.20\nipv6_prefix_li:\n  - prefix: 2001:db8:0:9\n    prefix_len: 64\n    iface: eth0\n    ip6_arpa_delegated: true\n",
  )
  .expect("parse ip.nt with warmup_started_ms");
  assert_eq!(parsed.warmup_started_ms, Some(1_000));

  block_on(async {
    let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new()).expect("plane");
    let root = TenantId::ROOT;
    let tenant_id = tenant(2);

    apply_ip_config(&plane, root, 1, &parsed, 1_000)
      .await
      .expect("apply warm host 1");
    apply_ip_config(&plane, root, 2, &host_cfg("h2", 100, 10, 21), 1_000)
      .await
      .expect("apply h2");
    complete_recovery(&plane, root, 1, true, true, 1_001)
      .await
      .expect("h1 online");
    complete_recovery(&plane, root, 2, true, true, 1_001)
      .await
      .expect("h2 online");

    let pool = plane
      .ip_pool_by_name(root, "default")
      .await
      .expect("pool")
      .expect("exists");
    let (domain, _) = plane
      .create_domain(tenant_id, "example.com", 1, pool.pool_id, 2)
      .await
      .expect("domain");

    // Fresh SourceRouter automatically picks up `HostIpRecord.warmup_started_ms` without manual
    // `register_warmup`, capping host 1 at 100 sends on day 0 and failing over to host 2.
    let mut router = SourceRouter::new();
    let req = SourceReq {
      tenant_id,
      root,
      domain_id: domain.domain_id,
      preferred_host_id: Some(1),
      target_only_v4: false,
      now_ms: 2_000,
    };
    for _ in 0..100 {
      assert!(matches!(
        router.select_source(&plane, &req).await.expect("day0 pick"),
        SourceChoice::LocalV6 { host_id: 1, .. }
      ));
    }
    assert!(matches!(
      router
        .select_source(&plane, &req)
        .await
        .expect("capped failover"),
      SourceChoice::PeerV6 { host_id: 2, .. }
    ));

    // BounceAction::SwitchSource (550 5.7.25) re-queues OUTBOX_PENDING on attempt < max_retry,
    // then tick_fenced_batch surfaces dead-lettered records when max_retry is exhausted.
    let task = plane
      .create_outbox(&make_outbox(domain.domain_id, "remote.example", 5_000))
      .await
      .expect("outbox");
    let mut sched = MailOutboxScheduler::new(SchedulerCfg {
      shard_bucket: task.shard_bucket,
      host_id: 1,
      lease_ms: 200,
      max_retry: 2,
      base_backoff_ms: 50,
      max_backoff_ms: 200,
    });
    sched.notify_due(5_000);
    let b1 = sched
      .tick_fenced_batch(&plane, tenant_id, 5_000)
      .await
      .expect("b1");
    assert_eq!(b1.claimed.len(), 1);
    assert!(b1.dead_lettered.is_empty());

    let switch_res = sched
      .complete_attempt_with_diag(
        &plane,
        tenant_id,
        &AttemptReport {
          outbox_id: task.outbox_id,
          outcome: AttemptOutcome::Permanent,
          host_id: 1,
          fence_token: b1.claimed[0].fence_token,
          smtp_code: Some(550),
          err_code: 550,
          now_ms: 5_010,
          mx_host: None,
          src_ip: None,
        },
        "5.7.25 Client host rejected: cannot find your reverse hostname PTR",
      )
      .await
      .expect("switch source retryable");
    assert_eq!(switch_res.record.state, OUTBOX_PENDING);

    // Exhaust second lease via timeout so tick_fenced_batch dead-letters and returns it.
    sched.notify_due(switch_res.record.next_attempt_ms);
    let b2 = sched
      .tick_fenced_batch(&plane, tenant_id, switch_res.record.next_attempt_ms)
      .await
      .expect("b2");
    assert_eq!(b2.claimed.len(), 1);
    assert_eq!(b2.claimed[0].record.attempt_cnt, 2);

    let expire_at = switch_res.record.next_attempt_ms + 250;
    sched.notify_due(expire_at);
    let b3 = sched
      .tick_fenced_batch(&plane, tenant_id, expire_at)
      .await
      .expect("b3 dead letter");
    assert!(b3.claimed.is_empty());
    assert_eq!(b3.dead_lettered.len(), 1);
    assert_eq!(b3.dead_lettered[0].outbox_id, task.outbox_id);
    assert_eq!(b3.dead_lettered[0].state, OUTBOX_FAILED);
  });
}
