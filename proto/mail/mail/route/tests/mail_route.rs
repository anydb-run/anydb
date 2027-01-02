//! Integration tests for mail routing, IPv6 leases and outbox scheduling.

use core::{
  future::Future,
  hint::spin_loop,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::path::Path;

use anydb_mail_core::{
  HEALTH_DEGRADED, HEALTH_ONLINE, HostHealthRecord, MailPlane, OUTBOX_DELIVERED, OUTBOX_FAILED,
  OUTBOX_LEASED, OUTBOX_PENDING, ObjBlobRef, OutboxReq, V6_ACTIVE, V6_COOLDOWN, V6_RETIRED,
};
use anydb_mail_route::{
  AttemptOutcome, AttemptReport, MailIpConfig, MailOutboxScheduler, SchedulerCfg, SourceChoice,
  SourceReq, apply_ip_config, complete_recovery, lease_recover, lease_retire, lease_soft_fail,
  load_ip_config, mark_host_offline, parse_ip_config, select_source,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_type::TenantId;

const IP_NT: &str = r#"
host_name: c-us-01
weight: 100
pool_li:
  - default
ipv4_li:
  - 198.51.100.10
ipv6_prefix_li:
  - prefix: 2001:db8:1::
    prefix_len: 64
    iface: eth0
    ip6_arpa_delegated: true
    enable_ndppd: false
"#;

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

fn tenant(raw: u64) -> TenantId {
  TenantId::new(raw).expect("non-zero tenant")
}

fn plane() -> MailPlane<MemKvStore, MemObjStore> {
  MailPlane::new(MemKvStore::new(), MemObjStore::new()).expect("mail plane")
}

fn config(host: &str, prefix_last: u8, ipv4_last: u8) -> MailIpConfig {
  MailIpConfig {
    host_name: host.to_owned(),
    weight: 100,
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

fn raw_outbox(domain_id: u64, now_ms: u64) -> OutboxReq<'static> {
  OutboxReq {
    tenant_id: TenantId::new(2).expect("tenant"),
    domain_id,
    account_id: None,
    message_id: 1,
    envelope_from: "sender@example.com",
    rcpt_domain: "target.example",
    rcpt_to_li: &[],
    raw_blob_ref: ObjBlobRef::default(),
    trace_id: 1,
    hop_depth: 0,
    now_ms,
  }
}

#[test]
fn ip_nt_parse_and_missing_file_disables_sender_role() {
  block_on(Box::pin(async {
    let cfg = parse_ip_config(IP_NT).expect("parse ip.nt");
    assert_eq!(cfg.host_name, "c-us-01");
    assert_eq!(cfg.weight, 100);
    assert_eq!(cfg.pool_li, vec!["default".to_owned()]);
    assert_eq!(cfg.ipv4_li, vec![[198, 51, 100, 10]]);
    assert_eq!(cfg.ipv6_prefix_li.len(), 1);
    let prefix = &cfg.ipv6_prefix_li[0];
    assert_eq!(
      prefix.prefix,
      [0x20, 0x01, 0x0d, 0xb8, 0x00, 0x01, 0x00, 0x00]
    );
    assert_eq!(prefix.prefix_len, 64);
    assert_eq!(prefix.iface, "eth0");
    assert!(prefix.ip6_arpa_delegated);
    assert!(!prefix.enable_ndppd);

    assert!(matches!(
      parse_ip_config(
        "host_name: x\npool_li:\n  - default\nipv4_li:\n  - 198.51.100.1\nipv6_prefix_li:\n  - prefix: 2001:db8:1::\n    prefix_len: 48\n"
      ),
      Err(anydb_mail_route::Error::InvalidArgument(_))
    ));
    assert!(matches!(
      parse_ip_config("host_name: x\nweight: nope\npool_li:\n  - default\n"),
      Err(anydb_mail_route::Error::InvalidArgument(_))
    ));
    // Incomplete IPv6 prefixes without `::` must be rejected instead of silently padded.
    assert!(matches!(
      parse_ip_config(
        "host_name: x\npool_li:\n  - default\nipv6_prefix_li:\n  - prefix: 2001:db8:1:2:3:4:5\n    prefix_len: 64\n"
      ),
      Err(anydb_mail_route::Error::InvalidArgument(_))
    ));
    assert!(matches!(
      parse_ip_config(
        "host_name: x\npool_li:\n  - default\nipv6_prefix_li:\n  - prefix: 2001:db8:0:9\n    prefix_len: 64\n"
      ),
      Err(anydb_mail_route::Error::InvalidArgument(_))
    ));
    let explicit_cidr = parse_ip_config(
      "host_name: x\npool_li:\n  - default\nipv6_prefix_li:\n  - prefix: 2001:db8:1::/64\n    prefix_len: 64\n",
    )
    .expect("explicit /64 prefix");
    assert_eq!(
      explicit_cidr.ipv6_prefix_li[0].prefix,
      [0x20, 0x01, 0x0d, 0xb8, 0x00, 0x01, 0x00, 0x00]
    );
    assert!(matches!(
      parse_ip_config(
        "host_name: x\npool_li:\n  - default\nipv6_prefix_li:\n  - prefix: 2001:db8:1::/48\n    prefix_len: 64\n"
      ),
      Err(anydb_mail_route::Error::InvalidArgument(_))
    ));

    let missing = Path::new("/nonexistent/anydb-mail-ip.nt");
    assert!(load_ip_config(missing).expect("missing ok").is_none());
  }));
}

#[test]
fn report_pool_membership_and_recovery_self_check() {
  block_on(Box::pin(async {
    let plane = plane();
    let root = TenantId::ROOT;
    let cfg = parse_ip_config(IP_NT).expect("cfg");
    let health = apply_ip_config(&plane, root, 1, &cfg, 10)
      .await
      .expect("apply");
    assert_eq!(health.health_state, HEALTH_DEGRADED);
    assert!(!health.v6_egress_ok);
    assert!(!health.v6_ptr_ready);
    let host_ip = plane
      .get_host_ip(root, 1)
      .await
      .expect("host")
      .expect("host exists");
    assert_eq!(host_ip.host_name, "c-us-01");
    assert_eq!(
      host_ip.v6_prefix_arr(),
      Some([0x20, 0x01, 0x0d, 0xb8, 0, 1, 0, 0])
    );
    assert_eq!(host_ip.ipv4_li(), vec![[198, 51, 100, 10]]);
    let pool = plane
      .ip_pool_by_name(root, "default")
      .await
      .expect("pool lookup")
      .expect("pool exists");
    assert!(pool.prefer_v6);
    let members = plane
      .list_pool_members(root, Some(pool.pool_id))
      .await
      .expect("list members")
      .len();
    assert_eq!(members, 2);

    apply_ip_config(&plane, root, 1, &cfg, 20)
      .await
      .expect("reapply");
    let pool_after = plane
      .ip_pool_by_name(root, "default")
      .await
      .expect("pool lookup after")
      .expect("pool exists after");
    assert_eq!(pool_after.pool_id, pool.pool_id);

    let degraded = complete_recovery(&plane, root, 1, true, false, 30)
      .await
      .expect("self check");
    assert_eq!(degraded.health_state, HEALTH_DEGRADED);
    assert!(!degraded.v6_ptr_ready);
    let online = complete_recovery(&plane, root, 1, true, true, 40)
      .await
      .expect("ptr ok");
    assert_eq!(online.health_state, HEALTH_ONLINE);
    assert!(online.v6_ptr_ready);
    assert_eq!(online.last_self_check_ms, 40);
    assert_eq!(online.last_ptr_check_ms, 40);

    let offline = mark_host_offline(&plane, root, 1, 50)
      .await
      .expect("offline");
    assert!(!offline.v6_egress_ok);
    assert!(!offline.v6_ptr_ready);
  }));
}

#[test]
fn source_selection_lease_cooldown_failover_and_ipv4_fallback() {
  block_on(Box::pin(async {
    let plane = plane();
    let root = TenantId::ROOT;
    let tenant_id = tenant(2);
    let cfg1 = config("host-a", 1, 10);
    let cfg2 = config("host-b", 2, 11);
    apply_ip_config(&plane, root, 1, &cfg1, 1)
      .await
      .expect("host1");
    apply_ip_config(&plane, root, 2, &cfg2, 1)
      .await
      .expect("host2");
    complete_recovery(&plane, root, 1, true, true, 2)
      .await
      .expect("host1 online");
    complete_recovery(&plane, root, 2, true, true, 2)
      .await
      .expect("host2 online");
    let pool = plane
      .ip_pool_by_name(root, "default")
      .await
      .expect("lookup")
      .expect("pool");
    let (domain, _) = plane
      .create_domain(tenant_id, "example.com", 1, pool.pool_id, 3)
      .await
      .expect("domain");
    let base_req = SourceReq {
      tenant_id,
      root,
      domain_id: domain.domain_id,
      preferred_host_id: Some(1),
      target_only_v4: false,
      now_ms: 100,
    };
    let local = select_source(&plane, &base_req).await.expect("local");
    let SourceChoice::LocalV6 { host_id, ipv6 } = local else {
      panic!("expected local v6, got {local:?}");
    };
    assert_eq!(host_id, 1);
    assert_eq!(&ipv6[..8], &[0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 1]);
    assert_eq!(
      &ipv6[8..],
      &v6pool::derive_iid(domain.domain_id, 1).to_be_bytes()
    );

    let soft = lease_soft_fail(&plane, tenant_id, domain.domain_id, 1, 1000, 110)
      .await
      .expect("cooldown");
    assert_eq!(soft.state, V6_COOLDOWN);
    assert_eq!(soft.cooldown_until_ms, 1110);
    assert_eq!(soft.soft_bounce_cnt, 1);
    let peer = select_source(
      &plane,
      &SourceReq {
        preferred_host_id: Some(1),
        now_ms: 200,
        ..base_req
      },
    )
    .await
    .expect("peer");
    assert!(matches!(peer, SourceChoice::PeerV6 { host_id: 2, .. }));

    let early = lease_recover(&plane, tenant_id, domain.domain_id, 1, 1109)
      .await
      .expect("early")
      .expect("lease");
    assert_eq!(early.state, V6_COOLDOWN);
    let recovered = lease_recover(&plane, tenant_id, domain.domain_id, 1, 1120)
      .await
      .expect("recover")
      .expect("lease");
    assert_eq!(recovered.state, V6_ACTIVE);
    assert_eq!(recovered.cooldown_until_ms, 0);
    let local_again = select_source(
      &plane,
      &SourceReq {
        preferred_host_id: Some(1),
        now_ms: 1130,
        ..base_req
      },
    )
    .await
    .expect("local again");
    assert!(matches!(
      local_again,
      SourceChoice::LocalV6 { host_id: 1, .. }
    ));

    mark_host_offline(&plane, root, 1, 1140)
      .await
      .expect("offline host1");
    let down = select_source(
      &plane,
      &SourceReq {
        preferred_host_id: Some(1),
        now_ms: 1150,
        ..base_req
      },
    )
    .await
    .expect("down");
    assert!(matches!(down, SourceChoice::PeerV6 { host_id: 2, .. }));

    lease_soft_fail(&plane, tenant_id, domain.domain_id, 2, 50, 1160)
      .await
      .expect("cooldown host2");
    let cooled = select_source(
      &plane,
      &SourceReq {
        preferred_host_id: Some(1),
        now_ms: 1170,
        ..base_req
      },
    )
    .await
    .expect("cooled");
    assert!(matches!(
      cooled,
      SourceChoice::Ipv4 {
        host_id: 2,
        pool_id,
        ipv4: [198, 51, 100, 11],
      } if pool_id == pool.pool_id
    ));

    let retired = lease_retire(&plane, tenant_id, domain.domain_id, 2, 1210)
      .await
      .expect("retire");
    assert_eq!(retired.state, V6_RETIRED);
    assert_eq!(retired.hard_bounce_cnt, 1);

    let no_v6 = select_source(
      &plane,
      &SourceReq {
        preferred_host_id: Some(1),
        now_ms: 1220,
        ..base_req
      },
    )
    .await
    .expect("no v6");
    match no_v6 {
      SourceChoice::Ipv4 {
        host_id,
        pool_id,
        ipv4,
      } => {
        assert_eq!(host_id, 2);
        assert_eq!(pool_id, pool.pool_id);
        assert_eq!(ipv4, [198, 51, 100, 11]);
      }
      other => panic!("expected ipv4 fallback, got {other:?}"),
    }
    assert_eq!(
      plane
        .get_v6_lease(tenant_id, domain.domain_id, 2)
        .await
        .expect("read retired")
        .expect("retired present")
        .state,
      V6_RETIRED
    );

    let ptr_failed = HostHealthRecord {
      host_id: 1,
      tenant_id: root.get(),
      health_state: HEALTH_ONLINE,
      v6_egress_ok: true,
      v6_ptr_ready: false,
      last_heartbeat_ms: 1300,
      last_self_check_ms: 1300,
      last_ptr_check_ms: 0,
    };
    plane
      .put_host_health(root, &ptr_failed)
      .await
      .expect("ptr failed");
    let fallback = select_source(
      &plane,
      &SourceReq {
        preferred_host_id: Some(1),
        now_ms: 1310,
        ..base_req
      },
    )
    .await
    .expect("ptr fallback");
    assert!(
      matches!(fallback, SourceChoice::Ipv4 { host_id: 1, ipv4, .. } if ipv4 == [198, 51, 100, 10])
    );

    mark_host_offline(&plane, root, 1, 1315)
      .await
      .expect("offline host1 again");
    let only_v4 = select_source(
      &plane,
      &SourceReq {
        preferred_host_id: Some(2),
        target_only_v4: true,
        now_ms: 1320,
        ..base_req
      },
    )
    .await
    .expect("only v4");
    assert!(
      matches!(only_v4, SourceChoice::Ipv4 { host_id: 2, ipv4, .. } if ipv4 == [198, 51, 100, 11])
    );
  }));
}

#[test]
fn v6_lease_conflict_linear_salt_reselection() {
  block_on(Box::pin(async {
    let plane = plane();
    let tenant_id = tenant(2);
    let prefix = v6pool::Prefix64::from_octets([0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 9]);
    let base_iid = v6pool::derive_iid(5, 7);
    let blocker = anydb_mail_core::V6LeaseRecord {
      domain_id: 99,
      host_id: 99,
      tenant_id: tenant_id.get(),
      ipv6_addr: prefix.compose(base_iid).octets().to_vec(),
      iid: base_iid,
      state: V6_ACTIVE,
      cooldown_until_ms: 0,
      soft_bounce_cnt: 0,
      hard_bounce_cnt: 0,
      updated_ms: 1,
    };
    plane
      .put_v6_lease(tenant_id, &blocker)
      .await
      .expect("blocker");
    let lease = plane
      .allocate_v6_lease(tenant_id, 5, 7, prefix, 2)
      .await
      .expect("salted lease");
    assert_ne!(lease.iid, base_iid);
    assert_eq!(lease.iid, v6pool::derive_iid(5, 8));
    assert_eq!(
      lease.ipv6_addr_arr(),
      Some(prefix.compose(lease.iid).octets())
    );
    assert_eq!(lease.state, V6_ACTIVE);
  }));
}

#[test]
fn scheduler_idle_zero_poll_backoff_transfer_and_delivery() {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let counter = store.clone();
    let plane = MailPlane::new(store, MemObjStore::new()).expect("plane");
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
    let first = plane
      .create_outbox(&raw_outbox(domain.domain_id, 10_000))
      .await
      .expect("outbox");
    let cfg = SchedulerCfg {
      shard_bucket: first.shard_bucket,
      host_id: 7,
      lease_ms: 500,
      max_retry: 3,
      base_backoff_ms: 100,
      max_backoff_ms: 1000,
    };
    let mut scheduler = MailOutboxScheduler::new(cfg);
    scheduler.notify_due(first.next_attempt_ms);
    let scans_before = counter.scan_call_cnt();
    for now_ms in 0..10_000 {
      let claimed = scheduler
        .tick(&plane, tenant_id, now_ms)
        .await
        .expect("idle tick");
      assert!(claimed.is_empty());
    }
    assert_eq!(counter.scan_call_cnt(), scans_before);

    let claimed = scheduler
      .tick(&plane, tenant_id, 10_000)
      .await
      .expect("claim1");
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].outbox_id, first.outbox_id);
    assert_eq!(claimed[0].state, OUTBOX_LEASED);
    assert_eq!(claimed[0].lease_owner_host_id, 7);
    assert_eq!(claimed[0].lease_until_ms, 10_500);
    assert_eq!(claimed[0].attempt_cnt, 1);
    assert!(counter.scan_call_cnt() > scans_before);

    let retry1 = scheduler
      .complete_attempt(
        &plane,
        tenant_id,
        &AttemptReport {
          outbox_id: first.outbox_id,
          outcome: AttemptOutcome::Retryable,
          host_id: 7,
          fence_token: claimed[0].fence_token,
          smtp_code: Some(421),
          err_code: 421,
          now_ms: 10_100,
          mx_host: None,
          src_ip: None,
        },
      )
      .await
      .expect("retry1");
    assert_eq!(retry1.state, OUTBOX_PENDING);
    assert!(
      (10_150..=10_200).contains(&retry1.next_attempt_ms),
      "expected jittered retry1 in [10150, 10200], got {}",
      retry1.next_attempt_ms
    );
    assert_eq!(retry1.last_err_code, 421);
    assert_eq!(scheduler.next_wake_ms(), Some(retry1.next_attempt_ms));

    assert!(
      scheduler
        .tick(&plane, tenant_id, retry1.next_attempt_ms - 1)
        .await
        .expect("sleep")
        .is_empty()
    );
    let claim2 = scheduler
      .tick(&plane, tenant_id, retry1.next_attempt_ms)
      .await
      .expect("claim2");
    assert_eq!(claim2[0].attempt_cnt, 2);
    let retry2 = scheduler
      .complete_attempt(
        &plane,
        tenant_id,
        &AttemptReport {
          outbox_id: first.outbox_id,
          outcome: AttemptOutcome::Retryable,
          host_id: 7,
          fence_token: claim2[0].fence_token,
          smtp_code: Some(451),
          err_code: 451,
          now_ms: retry1.next_attempt_ms,
          mx_host: None,
          src_ip: None,
        },
      )
      .await
      .expect("retry2");
    assert_eq!(retry2.state, OUTBOX_PENDING);
    assert!(
      (retry1.next_attempt_ms + 100..=retry1.next_attempt_ms + 200)
        .contains(&retry2.next_attempt_ms),
      "expected jittered retry2 in [{}, {}], got {}",
      retry1.next_attempt_ms + 100,
      retry1.next_attempt_ms + 200,
      retry2.next_attempt_ms
    );
    let claim3 = scheduler
      .tick(&plane, tenant_id, retry2.next_attempt_ms)
      .await
      .expect("claim3");
    assert_eq!(claim3[0].attempt_cnt, 3);
    let failed = scheduler
      .complete_attempt(
        &plane,
        tenant_id,
        &AttemptReport {
          outbox_id: first.outbox_id,
          outcome: AttemptOutcome::Retryable,
          host_id: 7,
          fence_token: claim3[0].fence_token,
          smtp_code: Some(451),
          err_code: 999,
          now_ms: retry2.next_attempt_ms,
          mx_host: None,
          src_ip: None,
        },
      )
      .await
      .expect("fail exhausted");
    assert_eq!(failed.state, OUTBOX_FAILED);
    assert_eq!(failed.last_err_code, 999);

    let second = plane
      .create_outbox(&raw_outbox(domain.domain_id, 20_000))
      .await
      .expect("outbox2");
    let mut transfer_sched = MailOutboxScheduler::new(SchedulerCfg {
      shard_bucket: second.shard_bucket,
      host_id: 7,
      ..cfg
    });
    let moved = transfer_sched
      .transfer_to_host(&plane, tenant_id, second.outbox_id, 8, 20_000)
      .await
      .expect("transfer");
    assert_eq!(moved.state, OUTBOX_PENDING);
    assert_eq!(moved.lease_owner_host_id, 8);
    assert_eq!(moved.next_attempt_ms, 20_000);

    let third = plane
      .create_outbox(&raw_outbox(domain.domain_id, 30_000))
      .await
      .expect("outbox3");
    let mut delivered_sched = MailOutboxScheduler::new(SchedulerCfg {
      shard_bucket: third.shard_bucket,
      host_id: 9,
      ..cfg
    });
    delivered_sched.notify_due(30_000);
    let claim = delivered_sched
      .tick(&plane, tenant_id, 30_000)
      .await
      .expect("claim3");
    assert_eq!(claim.len(), 1);
    let delivered = delivered_sched
      .complete_attempt(
        &plane,
        tenant_id,
        &AttemptReport {
          outbox_id: third.outbox_id,
          outcome: AttemptOutcome::Delivered,
          host_id: 9,
          fence_token: claim[0].fence_token,
          smtp_code: Some(250),
          err_code: 0,
          now_ms: 30_100,
          mx_host: None,
          src_ip: None,
        },
      )
      .await
      .expect("delivered");
    assert_eq!(delivered.state, OUTBOX_DELIVERED);
    assert_eq!(delivered.last_smtp_code, Some(250));
    assert_eq!(delivered.last_err_code, 0);
    assert_eq!(delivered.lease_owner_host_id, 0);
  }));
}
