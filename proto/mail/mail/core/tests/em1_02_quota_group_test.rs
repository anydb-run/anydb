//! EM1_02 integration tests: per-group mail quotas, inheritance priority,
//! timezone-offset lazy day rollover, burst rate limits, and atomic rollback.

use core::{
  future::Future,
  hint::spin_loop,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mail_core::{
  CreateAccountReq, DkimKeyring, Error, InboundMessageInput, MS_PER_UTC_DAY, MailPlane,
  OutboundMessageInput, QUOTA_MEMBER_ACCOUNT, QUOTA_MEMBER_DOMAIN, QUOTA_MEMBER_TENANT,
  QUOTA_SCOPE_ACCOUNT, QUOTA_SCOPE_DOMAIN, QUOTA_SCOPE_GROUP, QUOTA_SCOPE_TENANT,
  UpsertQuotaGroupReq, group_day_bucket, seconds_until_next_reset,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_type::TenantId;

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

fn new_plane() -> MailPlane<MemKvStore, MemObjStore> {
  MailPlane::new(MemKvStore::new(), MemObjStore::new())
    .expect("plane")
    .with_dkim_keyring(DkimKeyring::with_key(1, [0x24_u8; 32]))
}

fn tid(raw: u64) -> TenantId {
  TenantId::new(raw).expect("non-zero tenant")
}

#[test]
fn em1_02_group_inheritance_priority_account_over_domain_over_tenant() {
  block_on(Box::pin(async {
    let plane = new_plane();
    let sub_tid = tid(101);
    let other_tid = tid(102);

    let (dom1, _) = plane
      .create_domain(sub_tid, "dom1.example", 0, 1, 1)
      .await
      .expect("dom1");
    let (dom2, _) = plane
      .create_domain(sub_tid, "dom2.example", 0, 1, 2)
      .await
      .expect("dom2");
    let acct1 = plane
      .create_account(&CreateAccountReq {
        tenant_id: sub_tid,
        domain_id: dom1.domain_id,
        local_part: "vip",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 10 * 1024 * 1024,
        now_ms: 3,
      })
      .await
      .expect("acct1");
    let acct2 = plane
      .create_account(&CreateAccountReq {
        tenant_id: sub_tid,
        domain_id: dom1.domain_id,
        local_part: "std",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 10 * 1024 * 1024,
        now_ms: 4,
      })
      .await
      .expect("acct2");
    let acct3 = plane
      .create_account(&CreateAccountReq {
        tenant_id: sub_tid,
        domain_id: dom2.domain_id,
        local_part: "base",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 10 * 1024 * 1024,
        now_ms: 5,
      })
      .await
      .expect("acct3");

    let g_tenant = plane
      .upsert_quota_group(&UpsertQuotaGroupReq {
        tenant_id: sub_tid,
        group_id: None,
        group_name: "tenant-default",
        daily_send_limit: 2,
        daily_send_byte_limit: 0,
        daily_forward_limit: 0,
        burst_per_min: 0,
        reset_tz_offset_min: 0,
        enabled: true,
        now_ms: 10,
      })
      .await
      .expect("g_tenant");
    let g_domain = plane
      .upsert_quota_group(&UpsertQuotaGroupReq {
        tenant_id: sub_tid,
        group_id: None,
        group_name: "domain-tier",
        daily_send_limit: 4,
        daily_send_byte_limit: 0,
        daily_forward_limit: 0,
        burst_per_min: 0,
        reset_tz_offset_min: 0,
        enabled: true,
        now_ms: 11,
      })
      .await
      .expect("g_domain");
    let g_acct = plane
      .upsert_quota_group(&UpsertQuotaGroupReq {
        tenant_id: sub_tid,
        group_id: None,
        group_name: "vip-acct",
        daily_send_limit: 6,
        daily_send_byte_limit: 0,
        daily_forward_limit: 0,
        burst_per_min: 0,
        reset_tz_offset_min: 0,
        enabled: true,
        now_ms: 12,
      })
      .await
      .expect("g_acct");

    // Unique group_name within tenant enforced.
    assert!(matches!(
      plane
        .upsert_quota_group(&UpsertQuotaGroupReq {
          tenant_id: sub_tid,
          group_id: None,
          group_name: "VIP-ACCT",
          daily_send_limit: 9,
          daily_send_byte_limit: 0,
          daily_forward_limit: 0,
          burst_per_min: 0,
          reset_tz_offset_min: 0,
          enabled: true,
          now_ms: 13,
        })
        .await,
      Err(Error::Conflict)
    ));

    // Cross-tenant QUOTA_MEMBER_TENANT binding rejected.
    assert!(matches!(
      plane
        .assign_quota_group(
          sub_tid,
          QUOTA_MEMBER_TENANT,
          other_tid.get(),
          g_tenant.group_id,
          14
        )
        .await,
      Err(Error::PermissionDenied)
    ));

    plane
      .assign_quota_group(
        sub_tid,
        QUOTA_MEMBER_TENANT,
        sub_tid.get(),
        g_tenant.group_id,
        15,
      )
      .await
      .expect("assign tenant");
    plane
      .assign_quota_group(
        sub_tid,
        QUOTA_MEMBER_DOMAIN,
        dom1.domain_id,
        g_domain.group_id,
        16,
      )
      .await
      .expect("assign domain");
    plane
      .assign_quota_group(
        sub_tid,
        QUOTA_MEMBER_ACCOUNT,
        acct1.account_id,
        g_acct.group_id,
        17,
      )
      .await
      .expect("assign acct1");

    // Domain row reflects assigned quota_group_id.
    let loaded_dom1 = plane
      .get_domain(sub_tid, dom1.domain_id)
      .await
      .expect("get dom1")
      .expect("exists");
    assert_eq!(loaded_dom1.quota_group_id, g_domain.group_id);

    // Priority check: acct1 -> g_acct, acct2 -> g_domain, acct3 -> g_tenant.
    assert_eq!(
      plane
        .resolve_effective_quota_group(sub_tid, dom1.domain_id, Some(acct1.account_id))
        .await
        .expect("res acct1")
        .map(|g| g.group_id),
      Some(g_acct.group_id)
    );
    assert_eq!(
      plane
        .resolve_effective_quota_group(sub_tid, dom1.domain_id, Some(acct2.account_id))
        .await
        .expect("res acct2")
        .map(|g| g.group_id),
      Some(g_domain.group_id)
    );
    assert_eq!(
      plane
        .resolve_effective_quota_group(sub_tid, dom2.domain_id, Some(acct3.account_id))
        .await
        .expect("res acct3")
        .map(|g| g.group_id),
      Some(g_tenant.group_id)
    );

    // Reassigning acct1 overwrites prior binding cleanly; cascade=false blocks deleting referenced group.
    plane
      .assign_quota_group(
        sub_tid,
        QUOTA_MEMBER_ACCOUNT,
        acct1.account_id,
        g_domain.group_id,
        18,
      )
      .await
      .expect("reassign acct1");
    assert_eq!(
      plane
        .resolve_effective_quota_group(sub_tid, dom1.domain_id, Some(acct1.account_id))
        .await
        .expect("res acct1 updated")
        .map(|g| g.group_id),
      Some(g_domain.group_id)
    );
    assert!(matches!(
      plane
        .delete_quota_group(sub_tid, g_domain.group_id, false, 19)
        .await,
      Err(Error::Conflict)
    ));
    assert!(
      plane
        .delete_quota_group(sub_tid, g_domain.group_id, true, 20)
        .await
        .expect("cascade delete")
    );
    assert_eq!(
      plane
        .get_domain(sub_tid, dom1.domain_id)
        .await
        .expect("dom1")
        .expect("exists")
        .quota_group_id,
      0
    );
    assert_eq!(
      plane
        .resolve_effective_quota_group(sub_tid, dom1.domain_id, Some(acct1.account_id))
        .await
        .expect("falls back to tenant group")
        .map(|g| g.group_id),
      Some(g_tenant.group_id)
    );
  }));
}

#[test]
fn em1_02_shared_group_byte_and_count_limits_prevent_oversend_and_rollback_atomically() {
  block_on(Box::pin(async {
    let plane = new_plane();
    let tenant_id = tid(202);
    let (dom, _) = plane
      .create_domain(tenant_id, "shared.example", 0, 1, 1)
      .await
      .expect("dom");
    let alice = plane
      .create_account(&CreateAccountReq {
        tenant_id,
        domain_id: dom.domain_id,
        local_part: "alice",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 10 * 1024 * 1024,
        now_ms: 2,
      })
      .await
      .expect("alice");
    let bob = plane
      .create_account(&CreateAccountReq {
        tenant_id,
        domain_id: dom.domain_id,
        local_part: "bob",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 10 * 1024 * 1024,
        now_ms: 3,
      })
      .await
      .expect("bob");

    let raw_small = b"Subject: s\r\n\r\nhello".to_vec(); // 19 bytes
    let byte_cap = (raw_small.len() as u64) * 3 + 5;
    let grp = plane
      .upsert_quota_group(&UpsertQuotaGroupReq {
        tenant_id,
        group_id: None,
        group_name: "shared-team",
        daily_send_limit: 3,
        daily_send_byte_limit: byte_cap,
        daily_forward_limit: 0,
        burst_per_min: 0,
        reset_tz_offset_min: 0,
        enabled: true,
        now_ms: 5,
      })
      .await
      .expect("grp");
    plane
      .assign_quota_group(
        tenant_id,
        QUOTA_MEMBER_DOMAIN,
        dom.domain_id,
        grp.group_id,
        6,
      )
      .await
      .expect("bind dom");

    let day0 = 50 * MS_PER_UTC_DAY + 1_000;
    let two_rcpts = vec!["a@ext.example".to_owned(), "b@ext.example".to_owned()];
    let one_rcpt = vec!["c@ext.example".to_owned()];

    // Alice sends 2 recipients -> group sent_cnt = 2/3.
    plane
      .store_outbound_message(
        tenant_id,
        alice.account_id,
        &OutboundMessageInput {
          envelope_from: "alice@shared.example",
          envelope_to_li: &two_rcpts,
          rcpt_domain: "ext.example",
          raw_eml: &raw_small,
          rfc_message_id: Some("<m1@shared.example>"),
          subject: Some("m1"),
          bucket_resource_id: 1,
          trace_id: 1,
          hop_depth: 0,
          now_ms: day0,
        },
      )
      .await
      .expect("alice 2 rcpts");

    // Bob tries 2 recipients -> exceeds group daily_send_limit=3; must roll back ALL levels!
    let err_cnt = plane
      .store_outbound_message(
        tenant_id,
        bob.account_id,
        &OutboundMessageInput {
          envelope_from: "bob@shared.example",
          envelope_to_li: &two_rcpts,
          rcpt_domain: "ext.example",
          raw_eml: &raw_small,
          rfc_message_id: Some("<m2@shared.example>"),
          subject: Some("m2"),
          bucket_resource_id: 1,
          trace_id: 2,
          hop_depth: 0,
          now_ms: day0 + 10,
        },
      )
      .await;
    assert!(matches!(err_cnt, Err(Error::QuotaExceeded)));
    assert_eq!(
      plane
        .daily_quota_usage(tenant_id, QUOTA_SCOPE_ACCOUNT, bob.account_id, day0)
        .await
        .expect("bob 0"),
      0
    );
    assert_eq!(
      plane
        .daily_quota_usage(tenant_id, QUOTA_SCOPE_GROUP, grp.group_id, day0)
        .await
        .expect("group still 2"),
      2
    );

    // Bob tries oversized body exceeding daily_send_byte_limit -> rolls back too.
    let mut raw_huge = b"Subject: big\r\n\r\n".to_vec();
    raw_huge.extend_from_slice(&[b'x'; 200]);
    let err_byte = plane
      .store_outbound_message(
        tenant_id,
        bob.account_id,
        &OutboundMessageInput {
          envelope_from: "bob@shared.example",
          envelope_to_li: &one_rcpt,
          rcpt_domain: "ext.example",
          raw_eml: &raw_huge,
          rfc_message_id: Some("<m3@shared.example>"),
          subject: Some("m3"),
          bucket_resource_id: 1,
          trace_id: 3,
          hop_depth: 0,
          now_ms: day0 + 20,
        },
      )
      .await;
    assert!(matches!(err_byte, Err(Error::QuotaExceeded)));
    assert_eq!(
      plane
        .daily_quota_usage(tenant_id, QUOTA_SCOPE_DOMAIN, dom.domain_id, day0)
        .await
        .expect("dom still 2"),
      2
    );

    // Caller stage error rolls back all 4 quota scopes cleanly.
    let err_stage = plane
      .store_outbound_message_with(
        tenant_id,
        bob.account_id,
        &OutboundMessageInput {
          envelope_from: "bob@shared.example",
          envelope_to_li: &one_rcpt,
          rcpt_domain: "ext.example",
          raw_eml: &raw_small,
          rfc_message_id: Some("<m4@shared.example>"),
          subject: Some("m4"),
          bucket_resource_id: 1,
          trace_id: 4,
          hop_depth: 0,
          now_ms: day0 + 30,
        },
        |_w, _m, _o| Err::<(), Error>(Error::Conflict),
      )
      .await;
    assert!(matches!(err_stage, Err(Error::Conflict)));
    assert_eq!(
      plane
        .daily_quota_usage(tenant_id, QUOTA_SCOPE_TENANT, tenant_id.get(), day0)
        .await
        .expect("tenant still 2"),
      2
    );

    // Bob sends 1 small recipient -> succeeds, reaching 3/3.
    plane
      .store_outbound_message(
        tenant_id,
        bob.account_id,
        &OutboundMessageInput {
          envelope_from: "bob@shared.example",
          envelope_to_li: &one_rcpt,
          rcpt_domain: "ext.example",
          raw_eml: &raw_small,
          rfc_message_id: Some("<m5@shared.example>"),
          subject: Some("m5"),
          bucket_resource_id: 1,
          trace_id: 5,
          hop_depth: 0,
          now_ms: day0 + 40,
        },
      )
      .await
      .expect("bob 1 rcpt");
    let usage = plane
      .quota_group_usage_today(tenant_id, grp.group_id, day0 + 40)
      .await
      .expect("usage");
    assert_eq!(usage.sent_cnt, 3);
    assert_eq!(usage.sent_byte, (raw_small.len() as u64) * 2);
  }));
}

#[test]
fn em1_02_tz_offset_lazy_rollover_forward_limit_inbound_burst_and_purge() {
  block_on(Box::pin(async {
    let plane = new_plane();
    let tenant_id = tid(303);
    let (dom, _) = plane
      .create_domain(tenant_id, "tz.example", 0, 1, 1)
      .await
      .expect("dom");
    let acct = plane
      .create_account(&CreateAccountReq {
        tenant_id,
        domain_id: dom.domain_id,
        local_part: "u",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 10 * 1024 * 1024,
        now_ms: 2,
      })
      .await
      .expect("acct");

    // UTC+8 (+480 min): local midnight occurs at 16:00:00 UTC!
    let grp = plane
      .upsert_quota_group(&UpsertQuotaGroupReq {
        tenant_id,
        group_id: None,
        group_name: "apac-group",
        daily_send_limit: 1,
        daily_send_byte_limit: 0,
        daily_forward_limit: 2,
        burst_per_min: 4,
        reset_tz_offset_min: 480,
        enabled: true,
        now_ms: 5,
      })
      .await
      .expect("grp");
    plane
      .assign_quota_group(
        tenant_id,
        QUOTA_MEMBER_DOMAIN,
        dom.domain_id,
        grp.group_id,
        6,
      )
      .await
      .expect("bind");

    let utc_base = 100 * MS_PER_UTC_DAY;
    // 15:59:59 UTC => 23:59:59 UTC+8 (1 second before local reset).
    let before_local_midnight = utc_base + 16 * 3_600_000 - 1_000;
    // 16:00:01 UTC => 00:00:01 UTC+8 (still SAME UTC day, but NEW UTC+8 day!).
    let after_local_midnight = utc_base + 16 * 3_600_000 + 1_000;
    assert_eq!(
      group_day_bucket(before_local_midnight, 480) + 1,
      group_day_bucket(after_local_midnight, 480)
    );
    assert_eq!(seconds_until_next_reset(before_local_midnight, 480), 1);
    assert_eq!(seconds_until_next_reset(after_local_midnight, 480), 86_399);

    let raw = b"Subject: tz\r\n\r\nhi".to_vec();
    let one = vec!["r@ext.example".to_owned()];

    // Inbound delivery meters recv_cnt + recv_byte without consuming send quota.
    plane
      .store_inbound_message(
        tenant_id,
        acct.account_id,
        &InboundMessageInput {
          bucket_resource_id: 1,
          envelope_from: "s@ext.example",
          envelope_to_li: &one,
          rfc_message_id: "<in1@ext.example>",
          subject: "in",
          snippet: "hi",
          auth_result_mask: 0,
          raw_eml: &raw,
          now_ms: before_local_midnight - 10_000,
        },
        &[],
      )
      .await
      .expect("inbound");

    // 1 outbound fills daily_send_limit=1 before local midnight.
    plane
      .store_outbound_message(
        tenant_id,
        acct.account_id,
        &OutboundMessageInput {
          envelope_from: "u@tz.example",
          envelope_to_li: &one,
          rcpt_domain: "ext.example",
          raw_eml: &raw,
          rfc_message_id: Some("<o1@tz.example>"),
          subject: Some("o1"),
          bucket_resource_id: 1,
          trace_id: 10,
          hop_depth: 0,
          now_ms: before_local_midnight,
        },
      )
      .await
      .expect("send 1");

    let u_before = plane
      .quota_group_usage_today(tenant_id, grp.group_id, before_local_midnight)
      .await
      .expect("usage before");
    assert_eq!(u_before.sent_cnt, 1);
    assert_eq!(u_before.recv_cnt, 1);
    assert_eq!(u_before.recv_byte, raw.len() as u64);

    // 2 seconds later across UTC+8 midnight, counters reset lazily without background tasks!
    let u_after = plane
      .quota_group_usage_today(tenant_id, grp.group_id, after_local_midnight)
      .await
      .expect("usage after");
    assert_eq!(u_after.sent_cnt, 0);
    assert_eq!(u_after.recv_cnt, 0);

    // Next outbound succeeds immediately in new UTC+8 day.
    plane
      .store_outbound_message(
        tenant_id,
        acct.account_id,
        &OutboundMessageInput {
          envelope_from: "u@tz.example",
          envelope_to_li: &one,
          rcpt_domain: "ext.example",
          raw_eml: &raw,
          rfc_message_id: Some("<o2@tz.example>"),
          subject: Some("o2"),
          bucket_resource_id: 1,
          trace_id: 11,
          hop_depth: 0,
          now_ms: after_local_midnight,
        },
      )
      .await
      .expect("send after local rollover");

    // Forward limit = 2, burst_per_min = 4 (2 outbounds already consumed 2 slots in last 60s).
    plane
      .check_and_bump_forward_quota(
        tenant_id,
        dom.domain_id,
        1,
        raw.len() as u64,
        after_local_midnight + 1_000,
      )
      .await
      .expect("fwd 1");
    plane
      .check_and_bump_forward_quota(
        tenant_id,
        dom.domain_id,
        1,
        raw.len() as u64,
        after_local_midnight + 2_000,
      )
      .await
      .expect("fwd 2");

    // 3rd forward hits daily_forward_limit=2.
    assert!(matches!(
      plane
        .check_and_bump_forward_quota(
          tenant_id,
          dom.domain_id,
          1,
          raw.len() as u64,
          after_local_midnight + 3_000,
        )
        .await,
      Err(Error::QuotaExceeded)
    ));

    // Raise daily_forward_limit=10 to isolate sliding 60s burst_per_min=4 check.
    let _ = plane
      .upsert_quota_group(&UpsertQuotaGroupReq {
        tenant_id,
        group_id: Some(grp.group_id),
        group_name: "apac-group",
        daily_send_limit: 10,
        daily_send_byte_limit: 0,
        daily_forward_limit: 10,
        burst_per_min: 4,
        reset_tz_offset_min: 480,
        enabled: true,
        now_ms: after_local_midnight + 4_000,
      })
      .await
      .expect("raise limits");
    // Already used 4 slots within 60s -> 5th rejected by burst_per_min=4!
    assert!(matches!(
      plane
        .check_and_bump_forward_quota(
          tenant_id,
          dom.domain_id,
          1,
          raw.len() as u64,
          after_local_midnight + 10_000,
        )
        .await,
      Err(Error::QuotaExceeded)
    ));
    // After 61s sliding window expires -> succeeds again!
    plane
      .check_and_bump_forward_quota(
        tenant_id,
        dom.domain_id,
        1,
        raw.len() as u64,
        after_local_midnight + 65_000,
      )
      .await
      .expect("burst window recovered");

    // Cascade purge cleans quota groups and memberships cleanly.
    let purged = plane.cascade_purge_tenant(tenant_id).await.expect("purge");
    assert!(purged >= 2);
    assert!(
      plane
        .list_quota_groups(tenant_id)
        .await
        .expect("list empty")
        .is_empty()
    );
  }));
}
