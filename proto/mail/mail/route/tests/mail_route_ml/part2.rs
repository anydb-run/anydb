use super::*;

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
  assert!(!should_retire_v6(&invalid));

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
  assert!(should_retire_v6(&rdns));

  let rate = classify_bounce(Some(421), None, "4.7.0 Our system detected unusual rate");
  assert_eq!(rate.class, BounceClass::RateLimited);
  assert!(rate.throttle);
  assert!(should_cooldown_v6(&rate));
  assert!(!should_retire_v6(&rate));

  let spam = classify_bounce(Some(554), None, "5.7.1 blocked by DNSBL policy");
  assert_eq!(spam.class, BounceClass::IpReputation);
  assert!(should_retire_v6(&spam));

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

  block_on(Box::pin(async {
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
  }));
}

#[test]
fn ml23_attempt_report_persists_last_mx_host_and_src_ip() {
  use core::net::{IpAddr, Ipv4Addr, Ipv6Addr};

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
  }));
}

#[test]
fn ml25_persisted_warmup_and_switch_source_failover_dead_letter_batch() {
  use anydb_mail_route::parse_ip_config;

  let parsed = parse_ip_config(
    "host_name: warm-01\nweight: 100\nwarmup_started_ms: 1000\npool_li:\n  - default\nipv4_li:\n  - 198.51.100.20\nipv6_prefix_li:\n  - prefix: 2001:db8:0:9::\n    prefix_len: 64\n    iface: eth0\n    ip6_arpa_delegated: true\n",
  )
  .expect("parse ip.nt with warmup_started_ms");
  assert_eq!(parsed.warmup_started_ms, Some(1_000));

  block_on(Box::pin(async {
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
  }));
}
