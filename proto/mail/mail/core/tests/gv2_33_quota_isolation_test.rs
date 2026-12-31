//! Regression tests for `GV2_33`:
//! 1) `QUOTA_SCOPE_TENANT` stays pinned to `utc_today` across mixed-timezone groups
//! 2) `QUOTA_SCOPE_FORWARD` never collides across matching `group_id`/`domain_id`/`tenant_id`
//! 3) `BURST_WINDOWS` evicts expired/cold groups first without displacing active windows
//! 4) `MailDailyQuotaRecord` for forward-add rate limits keeps `sent_byte == 0`

use core::{
  future::Future,
  hint::spin_loop,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mail_core::{
  CreateAccountReq, DkimKeyring, Error, MS_PER_UTC_DAY, MailPlane, OutboundMessageInput,
  QUOTA_MEMBER_DOMAIN, QUOTA_SCOPE_FORWARD, QUOTA_SCOPE_FORWARD_DOMAIN, QUOTA_SCOPE_FORWARD_TENANT,
  QUOTA_SCOPE_TENANT, UpsertQuotaGroupReq,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_type::TenantId;

const QUOTA_SCOPE_FORWARD_ADD: u8 = 6;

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

fn tid(raw: u64) -> TenantId {
  TenantId::new(raw).expect("non-zero tenant")
}

fn new_plane_with_kv() -> (MailPlane<MemKvStore, MemObjStore>, MemKvStore) {
  let kv = MemKvStore::new();
  let plane = MailPlane::new(kv.clone(), MemObjStore::new())
    .expect("plane")
    .with_dkim_keyring(DkimKeyring::with_key(1, [0x33_u8; 32]));
  (plane, kv)
}

#[test]
fn gv2_33_cross_timezone_tenant_daily_bucket_accumulates_without_reset() {
  block_on(Box::pin(async {
    let (plane, _) = new_plane_with_kv();
    let tenant_id = tid(201);

    let (dom_east, _) = plane
      .create_domain(tenant_id, "east.example", 0, 1, 1)
      .await
      .expect("dom_east");
    let (dom_west, _) = plane
      .create_domain(tenant_id, "west.example", 0, 1, 2)
      .await
      .expect("dom_west");

    let acct_east = plane
      .create_account(&CreateAccountReq {
        tenant_id,
        domain_id: dom_east.domain_id,
        local_part: "alice",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 10 * 1024 * 1024,
        now_ms: 10,
      })
      .await
      .expect("acct_east");
    let acct_west = plane
      .create_account(&CreateAccountReq {
        tenant_id,
        domain_id: dom_west.domain_id,
        local_part: "bob",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 10 * 1024 * 1024,
        now_ms: 11,
      })
      .await
      .expect("acct_west");

    // UTC+8 vs UTC-8 differ in local day bucket at 20:00 UTC.
    let grp_east = plane
      .upsert_quota_group(&UpsertQuotaGroupReq {
        tenant_id,
        group_id: None,
        group_name: "east-utc-plus-8",
        daily_send_limit: 500,
        daily_send_byte_limit: 0,
        daily_forward_limit: 500,
        burst_per_min: 0,
        reset_tz_offset_min: 480,
        enabled: true,
        now_ms: 12,
      })
      .await
      .expect("grp_east");
    let grp_west = plane
      .upsert_quota_group(&UpsertQuotaGroupReq {
        tenant_id,
        group_id: None,
        group_name: "west-utc-minus-8",
        daily_send_limit: 500,
        daily_send_byte_limit: 0,
        daily_forward_limit: 500,
        burst_per_min: 0,
        reset_tz_offset_min: -480,
        enabled: true,
        now_ms: 13,
      })
      .await
      .expect("grp_west");

    plane
      .assign_quota_group(
        tenant_id,
        QUOTA_MEMBER_DOMAIN,
        dom_east.domain_id,
        grp_east.group_id,
        14,
      )
      .await
      .expect("assign east");
    plane
      .assign_quota_group(
        tenant_id,
        QUOTA_MEMBER_DOMAIN,
        dom_west.domain_id,
        grp_west.group_id,
        15,
      )
      .await
      .expect("assign west");

    // 20:00 UTC -> UTC+8 is already 04:00 next day, UTC-8 is 12:00 same day.
    let send_ms = 20_000 * MS_PER_UTC_DAY + 20 * 3_600_000;
    let rcpts = ["rcpt@external.example".to_string()];
    let raw_eml = b"Subject: tz\r\n\r\nhi";

    for i in 0..100_usize {
      let (acct_id, from_addr) = if i % 2 == 0 {
        (acct_east.account_id, "alice@east.example")
      } else {
        (acct_west.account_id, "bob@west.example")
      };
      let msg_id = format!("<m{i}@tz.example>");
      plane
        .store_outbound_message(
          tenant_id,
          acct_id,
          &OutboundMessageInput {
            envelope_from: from_addr,
            envelope_to_li: &rcpts,
            rcpt_domain: "external.example",
            raw_eml,
            rfc_message_id: Some(&msg_id),
            subject: Some("tz"),
            bucket_resource_id: 1,
            trace_id: (i as u64) + 1,
            hop_depth: 0,
            now_ms: send_ms + i as u64,
          },
        )
        .await
        .expect("outbound send");
    }

    assert_eq!(
      plane
        .daily_quota_usage(tenant_id, QUOTA_SCOPE_TENANT, tenant_id.get(), send_ms)
        .await
        .expect("tenant usage"),
      100
    );
    let east_today = plane
      .quota_group_usage_today(tenant_id, grp_east.group_id, send_ms)
      .await
      .expect("east today");
    let west_today = plane
      .quota_group_usage_today(tenant_id, grp_west.group_id, send_ms)
      .await
      .expect("west today");
    assert_eq!(east_today.sent_cnt, 50);
    assert_eq!(west_today.sent_cnt, 50);
  }));
}

#[test]
fn gv2_33_forward_scope_ids_never_collide_between_group_domain_and_tenant() {
  block_on(Box::pin(async {
    let (plane, _) = new_plane_with_kv();
    // Tenant 1 with first domain (domain_id == 1) and first group (group_id == 1).
    let tenant_id = tid(1);
    let (dom, _) = plane
      .create_domain(tenant_id, "collide.example", 0, 1, 1)
      .await
      .expect("dom1");
    assert_eq!(dom.domain_id, 1);

    let grp = plane
      .upsert_quota_group(&UpsertQuotaGroupReq {
        tenant_id,
        group_id: None,
        group_name: "g1",
        daily_send_limit: 100,
        daily_send_byte_limit: 0,
        daily_forward_limit: 100,
        burst_per_min: 0,
        reset_tz_offset_min: 0,
        enabled: true,
        now_ms: 2,
      })
      .await
      .expect("grp1");
    assert_eq!(grp.group_id, 1);

    let day_ms = 20_100 * MS_PER_UTC_DAY + 1_000;

    // 1. Forward 3 times under group_id=1.
    plane
      .assign_quota_group(
        tenant_id,
        QUOTA_MEMBER_DOMAIN,
        dom.domain_id,
        grp.group_id,
        3,
      )
      .await
      .expect("bind");
    for i in 0..3_u64 {
      plane
        .check_and_bump_forward_quota(tenant_id, dom.domain_id, 1, 64, day_ms + i)
        .await
        .expect("group forward");
    }

    // 2. Unbind domain from group and forward 5 times under domain_id=1 (no group).
    plane
      .assign_quota_group(tenant_id, QUOTA_MEMBER_DOMAIN, dom.domain_id, 0, 4)
      .await
      .expect("unbind");
    for i in 0..5_u64 {
      plane
        .check_and_bump_forward_quota(tenant_id, dom.domain_id, 1, 64, day_ms + 10 + i)
        .await
        .expect("domain forward");
    }

    // 3. Forward 2 times without domain or group (tenant_id=1 fallback).
    for i in 0..2_u64 {
      plane
        .check_and_bump_forward_quota(tenant_id, 0, 1, 64, day_ms + 20 + i)
        .await
        .expect("tenant forward");
    }

    let grp_fwd = plane
      .daily_quota_record(tenant_id, QUOTA_SCOPE_FORWARD, 1, day_ms)
      .await
      .expect("grp_fwd");
    let dom_fwd = plane
      .daily_quota_record(tenant_id, QUOTA_SCOPE_FORWARD_DOMAIN, 1, day_ms)
      .await
      .expect("dom_fwd");
    let ten_fwd = plane
      .daily_quota_record(tenant_id, QUOTA_SCOPE_FORWARD_TENANT, 1, day_ms)
      .await
      .expect("ten_fwd");
    assert_eq!(grp_fwd.forward_cnt, 3);
    assert_eq!(dom_fwd.forward_cnt, 5);
    assert_eq!(ten_fwd.forward_cnt, 2);
  }));
}

#[test]
fn gv2_33_burst_windows_protect_active_window_across_4096_cold_groups_and_per_tenant_cap() {
  block_on(Box::pin(async {
    let (plane, _) = new_plane_with_kv();
    let active_tid = tid(500);
    let (active_dom, _) = plane
      .create_domain(active_tid, "active.example", 0, 1, 1)
      .await
      .expect("active dom");
    let active_grp = plane
      .upsert_quota_group(&UpsertQuotaGroupReq {
        tenant_id: active_tid,
        group_id: None,
        group_name: "active-burst",
        daily_send_limit: 100,
        daily_send_byte_limit: 0,
        daily_forward_limit: 100,
        burst_per_min: 3,
        reset_tz_offset_min: 0,
        enabled: true,
        now_ms: 2,
      })
      .await
      .expect("active grp");
    plane
      .assign_quota_group(
        active_tid,
        QUOTA_MEMBER_DOMAIN,
        active_dom.domain_id,
        active_grp.group_id,
        3,
      )
      .await
      .expect("assign active");

    let t0 = 20_200 * MS_PER_UTC_DAY + 100_000;
    for i in 0..3_u64 {
      plane
        .check_and_bump_forward_quota(active_tid, active_dom.domain_id, 1, 64, t0 + i)
        .await
        .expect("fill active burst");
    }
    assert!(matches!(
      plane
        .check_and_bump_forward_quota(active_tid, active_dom.domain_id, 1, 64, t0 + 5)
        .await,
      Err(Error::QuotaExceeded)
    ));

    // Flood 4,200 cold one-shot groups across distinct tenants within the 60s window.
    for idx in 0..4_200_u64 {
      let cold_tid = tid(10_000 + idx);
      let dom_name = format!("cold-{idx}.example");
      let (dom, _) = plane
        .create_domain(cold_tid, &dom_name, 0, 1, 1)
        .await
        .expect("cold dom");
      let grp = plane
        .upsert_quota_group(&UpsertQuotaGroupReq {
          tenant_id: cold_tid,
          group_id: None,
          group_name: "cold",
          daily_send_limit: 100,
          daily_send_byte_limit: 0,
          daily_forward_limit: 100,
          burst_per_min: 10,
          reset_tz_offset_min: 0,
          enabled: true,
          now_ms: 2,
        })
        .await
        .expect("cold grp");
      plane
        .assign_quota_group(
          cold_tid,
          QUOTA_MEMBER_DOMAIN,
          dom.domain_id,
          grp.group_id,
          3,
        )
        .await
        .expect("assign cold");
      plane
        .check_and_bump_forward_quota(cold_tid, dom.domain_id, 1, 64, t0 + 10 + idx)
        .await
        .expect("cold group burst");
    }

    // Active window must NOT have been evicted by 4,200 cold groups!
    assert!(matches!(
      plane
        .check_and_bump_forward_quota(active_tid, active_dom.domain_id, 1, 64, t0 + 5_000)
        .await,
      Err(Error::QuotaExceeded)
    ));

    // Single noisy tenant creating >64 distinct active groups is capped by per-tenant limit.
    let spam_tid = tid(600);
    let mut hit_per_tenant_cap = false;
    for idx in 0..80_u64 {
      let dom_name = format!("spam-{idx}.example");
      let (dom, _) = plane
        .create_domain(spam_tid, &dom_name, 0, 1, 1)
        .await
        .expect("spam dom");
      let grp_name = format!("spam-grp-{idx}");
      let grp = plane
        .upsert_quota_group(&UpsertQuotaGroupReq {
          tenant_id: spam_tid,
          group_id: None,
          group_name: &grp_name,
          daily_send_limit: 100,
          daily_send_byte_limit: 0,
          daily_forward_limit: 100,
          burst_per_min: 10,
          reset_tz_offset_min: 0,
          enabled: true,
          now_ms: 2,
        })
        .await
        .expect("spam grp");
      plane
        .assign_quota_group(
          spam_tid,
          QUOTA_MEMBER_DOMAIN,
          dom.domain_id,
          grp.group_id,
          3,
        )
        .await
        .expect("assign spam");
      if matches!(
        plane
          .check_and_bump_forward_quota(spam_tid, dom.domain_id, 1, 64, t0 + 6_000 + idx)
          .await,
        Err(Error::QuotaExceeded)
      ) {
        hit_per_tenant_cap = true;
        break;
      }
    }
    assert!(hit_per_tenant_cap);
  }));
}

#[test]
fn gv2_33_repeated_drop_and_expiry_reacquire_never_duplicates_fifo_or_evicts_hot() {
  block_on(Box::pin(async {
    let (plane, _) = new_plane_with_kv();
    let tenant_id = tid(900);
    let (dom, _) = plane
      .create_domain(tenant_id, "drop-reacquire.example", 0, 1, 1)
      .await
      .expect("dom");
    let acct = plane
      .create_account(&CreateAccountReq {
        tenant_id,
        domain_id: dom.domain_id,
        local_part: "sender",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 10 * 1024 * 1024,
        now_ms: 1,
      })
      .await
      .expect("acct");
    let grp = plane
      .upsert_quota_group(&UpsertQuotaGroupReq {
        tenant_id,
        group_id: None,
        group_name: "drop-hot",
        daily_send_limit: 10_000,
        daily_send_byte_limit: 0,
        daily_forward_limit: 10_000,
        burst_per_min: 2,
        reset_tz_offset_min: 0,
        enabled: true,
        now_ms: 2,
      })
      .await
      .expect("grp");
    plane
      .assign_quota_group(
        tenant_id,
        QUOTA_MEMBER_DOMAIN,
        dom.domain_id,
        grp.group_id,
        3,
      )
      .await
      .expect("assign");

    let rcpts = ["ext@remote.example".to_string()];
    let raw_eml = b"Subject: retry\r\n\r\nhi";
    let base_ms = 20_400 * MS_PER_UTC_DAY + 1_000;

    // 5,000 uncommitted send attempts drop BurstPermit on the exact same key; fifo stays 1:1.
    for i in 0..5_000_u64 {
      let msg_id = format!("<drop{i}@drop-reacquire.example>");
      let res = plane
        .store_outbound_message_with(
          tenant_id,
          acct.account_id,
          &OutboundMessageInput {
            envelope_from: "sender@drop-reacquire.example",
            envelope_to_li: &rcpts,
            rcpt_domain: "remote.example",
            raw_eml,
            rfc_message_id: Some(&msg_id),
            subject: Some("retry"),
            bucket_resource_id: 1,
            trace_id: i + 1,
            hop_depth: 0,
            now_ms: base_ms + i,
          },
          |_w, _m, _o| Err::<(), Error>(Error::Conflict),
        )
        .await;
      assert!(matches!(res, Err(Error::Conflict)));
    }

    // Expire and re-acquire across 65s windows while clearing any stale fifo entries.
    let active_ms = base_ms + 70_000;
    plane
      .check_and_bump_forward_quota(tenant_id, dom.domain_id, 1, 64, active_ms)
      .await
      .expect("1st send after expiry");
    plane
      .check_and_bump_forward_quota(tenant_id, dom.domain_id, 1, 64, active_ms + 1)
      .await
      .expect("2nd send hits burst=2");

    // Flood 4,200 cold groups across other tenants to force evict_cold_or_expired Pass 2.
    for idx in 0..4_200_u64 {
      let cold_tid = tid(20_000 + idx);
      let dname = format!("c{idx}.example");
      let (cdom, _) = plane
        .create_domain(cold_tid, &dname, 0, 1, 1)
        .await
        .expect("cold dom");
      let cgrp = plane
        .upsert_quota_group(&UpsertQuotaGroupReq {
          tenant_id: cold_tid,
          group_id: None,
          group_name: "cgrp",
          daily_send_limit: 100,
          daily_send_byte_limit: 0,
          daily_forward_limit: 100,
          burst_per_min: 10,
          reset_tz_offset_min: 0,
          enabled: true,
          now_ms: 2,
        })
        .await
        .expect("cold grp");
      plane
        .assign_quota_group(
          cold_tid,
          QUOTA_MEMBER_DOMAIN,
          cdom.domain_id,
          cgrp.group_id,
          3,
        )
        .await
        .expect("assign cold");
      plane
        .check_and_bump_forward_quota(cold_tid, cdom.domain_id, 1, 64, active_ms + 10 + idx)
        .await
        .expect("cold send");
    }

    // Hot group must NOT be evicted by duplicate fifo tombstones from earlier Drops!
    assert!(matches!(
      plane
        .check_and_bump_forward_quota(tenant_id, dom.domain_id, 1, 64, active_ms + 5_000)
        .await,
      Err(Error::QuotaExceeded)
    ));
  }));
}

#[test]
fn gv2_33_group_name_conflict_and_forward_add_formal_window_fields() {
  block_on(Box::pin(async {
    let (plane, _kv) = new_plane_with_kv();
    let tenant_id = tid(700);
    let _ = plane
      .upsert_quota_group(&UpsertQuotaGroupReq {
        tenant_id,
        group_id: None,
        group_name: "UniqueTeam",
        daily_send_limit: 10,
        daily_send_byte_limit: 0,
        daily_forward_limit: 10,
        burst_per_min: 0,
        reset_tz_offset_min: 0,
        enabled: true,
        now_ms: 100,
      })
      .await
      .expect("create initial group");
    assert!(matches!(
      plane
        .upsert_quota_group(&UpsertQuotaGroupReq {
          tenant_id,
          group_id: None,
          group_name: "uniqueteam",
          daily_send_limit: 20,
          daily_send_byte_limit: 0,
          daily_forward_limit: 20,
          burst_per_min: 0,
          reset_tz_offset_min: 0,
          enabled: true,
          now_ms: 101,
        })
        .await,
      Err(Error::Conflict)
    ));

    let add_ms = 20_300 * MS_PER_UTC_DAY + 5_000;
    let _ = plane
      .add_forward_dest(tenant_id, "fwd-formal@ext.example", add_ms)
      .await
      .expect("add_forward_dest");

    // Verify MailDailyQuotaRecord for QUOTA_SCOPE_FORWARD_ADD no longer puts timestamp in sent_byte.
    let row = plane
      .daily_quota_record(tenant_id, QUOTA_SCOPE_FORWARD_ADD, 0, add_ms)
      .await
      .expect("get quota row");
    assert_eq!(row.sent_cnt, 1);
    assert_eq!(row.sent_byte, 0, "sent_byte must not hold timestamp");
    assert_eq!(row.updated_ms, add_ms);
  }));
}
