use super::*;

#[test]
fn ml17_cas_fence_prevents_concurrent_double_claim_and_stale_completion() {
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
  }));
}

#[test]
fn ml17_ordered_due_window_scan_avoids_full_table_scan_and_caps_max_retry() {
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
  }));
}

#[test]
fn ml17_transfer_to_host_enforces_target_owner_and_advances_fence() {
  block_on(Box::pin(async {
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
  }));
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

  assert_eq!(jittered_backoff_ms(0, 60_000, 1, 7), 0);
  assert_eq!(jittered_backoff_ms(1_000, 0, 1, 7), 0);
  for seed in 1_u64..=16 {
    let first = jittered_backoff_ms(100, 1_000, 1, seed);
    assert!((50..=100).contains(&first));
    assert_eq!(first, jittered_backoff_ms(100, 1_000, 1, seed));
    let zero_attempt = jittered_backoff_ms(100, 1_000, 0, seed);
    assert!((50..=100).contains(&zero_attempt));
    let clamped = jittered_backoff_ms(10_000, 1_000, 1, seed);
    assert!((500..=1_000).contains(&clamped));
    let saturated = jittered_backoff_ms(u64::MAX, u64::MAX, u16::MAX, seed);
    assert!(saturated >= u64::MAX / 2);
  }

  block_on(Box::pin(async {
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
    assert!(c0.bounce.expect("verdict").throttle);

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
  }));
}
