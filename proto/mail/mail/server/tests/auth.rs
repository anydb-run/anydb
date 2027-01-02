//! Integration tests for `AuthState` bounded S3-FIFO epoch and failure tables.

use core::{
  future::Future,
  hint::spin_loop,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mail_core::{CreateAccountReq, MailPlane};
use anydb_mail_server::{
  AUTH_FAIL_BACKOFF_MS, AUTH_FAIL_LIMIT, AUTH_IP_FAIL_LIMIT, AuthState, MailServer,
  MailServerConfig, auth_fail_backoff_ms,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_type::TenantId;

mod support;
use support::TestNoopEmitter;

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

#[test]
fn fail_backoff_blocks_after_limit_without_invoking_kdf_and_survives_flood() {
  block_on(Box::pin(async {
    let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new()).expect("plane");
    let tenant_id = TenantId::new(2).expect("tenant");
    let pool = plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("pool");
    let (domain, _) = plane
      .create_domain(tenant_id, "example.com", 1, pool.pool_id, 1)
      .await
      .expect("domain");
    plane
      .verify_domain(tenant_id, domain.domain_id, 2)
      .await
      .expect("verify");
    plane
      .create_account(&CreateAccountReq {
        tenant_id,
        domain_id: domain.domain_id,
        local_part: "alice",
        password: b"pass-v1",
        principal_id: Some(9),
        storage_quota_byte: 1024 * 1024,
        now_ms: 3,
      })
      .await
      .expect("account");

    let auth = AuthState::new(60_000, 16 * 1024).expect("auth");
    // Trigger AUTH_FAIL_LIMIT failed attempts for alice@example.com.
    for _ in 0..AUTH_FAIL_LIMIT {
      assert!(
        auth
          .authenticate(&plane, "mail.example.com", "alice@example.com", b"wrong")
          .await
          .expect("auth")
          .is_none()
      );
    }
    let kdf_before_backoff = auth.stats().kdf_cnt;
    assert_eq!(kdf_before_backoff, u64::from(AUTH_FAIL_LIMIT));

    // While backed off, even the right password is rejected without invoking KDF.
    assert!(
      auth
        .authenticate(&plane, "mail.example.com", "alice@example.com", b"pass-v1")
        .await
        .expect("backed off")
        .is_none()
    );
    assert_eq!(auth.stats().kdf_cnt, kdf_before_backoff);

    // Flooding 4,500+ distinct failure keys exercises S3-FIFO bounded eviction in O(1).
    for idx in 0..4500_u64 {
      assert!(
        auth
          .authenticate(
            &plane,
            "mail.example.com",
            &format!("unknown{idx}@example.com"),
            b"wrong"
          )
          .await
          .expect("flood")
          .is_none()
      );
    }
  }));
}

#[test]
fn fail_backoff_ms_doubles_past_limit_and_caps_at_32x() {
  // Below the limit the window stays at the base floor.
  assert_eq!(
    auth_fail_backoff_ms(1, AUTH_FAIL_LIMIT),
    AUTH_FAIL_BACKOFF_MS
  );
  assert_eq!(
    auth_fail_backoff_ms(AUTH_FAIL_LIMIT, AUTH_FAIL_LIMIT),
    AUTH_FAIL_BACKOFF_MS
  );
  // Each extra failure doubles the window until the 32x ceiling.
  for shift in 0..=5_u32 {
    let count = AUTH_FAIL_LIMIT + shift;
    let expect = AUTH_FAIL_BACKOFF_MS * (1_u64 << shift);
    assert_eq!(auth_fail_backoff_ms(count, AUTH_FAIL_LIMIT), expect);
  }
  // Saturated failures clamp at 32x instead of shifting past u64.
  let capped = AUTH_FAIL_BACKOFF_MS * 32;
  assert_eq!(
    auth_fail_backoff_ms(AUTH_FAIL_LIMIT + 6, AUTH_FAIL_LIMIT),
    capped
  );
  assert_eq!(auth_fail_backoff_ms(u32::MAX, AUTH_FAIL_LIMIT), capped);
  // A zero threshold still yields the base window on the first failure.
  assert_eq!(auth_fail_backoff_ms(1, 0), AUTH_FAIL_BACKOFF_MS * 2);
}

#[test]
fn epoch_invalidation_blocks_stale_hits_after_100k_evictions() {
  block_on(Box::pin(async {
    let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new()).expect("plane");
    let tenant_id = TenantId::new(2).expect("tenant");
    let pool = plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("pool");
    let (domain, _) = plane
      .create_domain(tenant_id, "example.com", 1, pool.pool_id, 1)
      .await
      .expect("domain");
    plane
      .verify_domain(tenant_id, domain.domain_id, 2)
      .await
      .expect("verify");
    let account = plane
      .create_account(&CreateAccountReq {
        tenant_id,
        domain_id: domain.domain_id,
        local_part: "alice",
        password: b"pass-v1",
        principal_id: Some(9),
        storage_quota_byte: 1024 * 1024,
        now_ms: 3,
      })
      .await
      .expect("account");

    let server = MailServer::try_with_parts(plane, MailServerConfig::default(), TestNoopEmitter)
      .expect("valid test mail server");
    let first = server
      .authenticate("mail.example.com", "alice@example.com", b"pass-v1")
      .await
      .expect("auth")
      .expect("principal");
    assert_eq!(first.account_id, account.account_id);
    assert_eq!(server.auth_stats().cache_miss_cnt, 1);

    // Hit cache before invalidation.
    let cached = server
      .authenticate("mail.example.com", "alice@example.com", b"pass-v1")
      .await
      .expect("auth")
      .expect("cached principal");
    assert_eq!(cached.account_id, account.account_id);
    assert_eq!(cached.principal_id, Some(9));
    assert_eq!(server.auth_stats().cache_hit_cnt, 1);

    // Change password and invalidate target account, then flood 100,000 other
    // invalidations so the target account's entry is evicted from `epoch_map`.
    server
      .plane()
      .set_account_password(tenant_id, account.account_id, b"pass-v2", 10)
      .await
      .expect("set pw");
    server.invalidate_account(tenant_id, account.account_id);
    for idx in 1..=100_000_u64 {
      server.invalidate_account(tenant_id, account.account_id + idx);
    }

    // Even after `epoch_map` eviction, the old password must never hit stale cache.
    assert!(
      server
        .authenticate("mail.example.com", "alice@example.com", b"pass-v1")
        .await
        .expect("old pw")
        .is_none()
    );
    let updated = server
      .authenticate("mail.example.com", "alice@example.com", b"pass-v2")
      .await
      .expect("new pw")
      .expect("new principal");
    assert_eq!(updated.account_id, account.account_id);
    assert_eq!(updated.principal_id, Some(9));
  }));
}

#[test]
fn epoch_eviction_preserves_unrelated_tenant_cache_and_reload_preserves_backoff() {
  block_on(Box::pin(async {
    let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new()).expect("plane");
    let tenant_a = TenantId::new(2).expect("tenant a");
    let tenant_b = TenantId::new(3).expect("tenant b");
    let pool = plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("pool");

    let (dom_a, _) = plane
      .create_domain(tenant_a, "alpha.example", 1, pool.pool_id, 1)
      .await
      .expect("dom a");
    plane
      .verify_domain(tenant_a, dom_a.domain_id, 2)
      .await
      .expect("verify a");
    plane
      .create_account(&CreateAccountReq {
        tenant_id: tenant_a,
        domain_id: dom_a.domain_id,
        local_part: "alice",
        password: b"alpha-secret",
        principal_id: Some(11),
        storage_quota_byte: 1024 * 1024,
        now_ms: 3,
      })
      .await
      .expect("acct a");

    let (dom_b, _) = plane
      .create_domain(tenant_b, "beta.example", 1, pool.pool_id, 1)
      .await
      .expect("dom b");
    plane
      .verify_domain(tenant_b, dom_b.domain_id, 2)
      .await
      .expect("verify b");
    let acct_b = plane
      .create_account(&CreateAccountReq {
        tenant_id: tenant_b,
        domain_id: dom_b.domain_id,
        local_part: "bob",
        password: b"beta-secret",
        principal_id: Some(22),
        storage_quota_byte: 1024 * 1024,
        now_ms: 3,
      })
      .await
      .expect("acct b");

    let mut server =
      MailServer::try_with_parts(plane, MailServerConfig::default(), TestNoopEmitter)
        .expect("valid test mail server");
    let auth_a = server
      .authenticate("10.0.0.1", "alice@alpha.example", b"alpha-secret")
      .await
      .expect("auth a")
      .expect("principal a");
    assert_eq!(auth_a.mailbox, "alice@alpha.example");
    assert_eq!(auth_a.principal_id, Some(11));
    assert_eq!(server.auth_stats().kdf_cnt, 1);

    // Tenant B triggers 10,000 invalidations overflowing AUTH_EPOCH_CAP (4096).
    for idx in 1..=10_000_u64 {
      server.invalidate_account(tenant_b, acct_b.account_id + idx);
    }

    // Tenant A's positive auth cache MUST remain intact (zero cross-tenant eviction wipe).
    let cached_a = server
      .authenticate("10.0.0.1", "alice@alpha.example", b"alpha-secret")
      .await
      .expect("cached a")
      .expect("cached principal a");
    assert_eq!(cached_a.account_id, auth_a.account_id);
    assert_eq!(cached_a.mailbox, "alice@alpha.example");
    assert_eq!(server.auth_stats().cache_hit_cnt, 1);
    assert_eq!(server.auth_stats().kdf_cnt, 1);

    // Trigger per-IP failure stuffing backoff on 198.51.100.9, then reload config.
    for idx in 0..AUTH_IP_FAIL_LIMIT {
      assert!(
        server
          .authenticate(
            "198.51.100.9",
            &format!("spray{idx}@alpha.example"),
            b"wrong"
          )
          .await
          .expect("spray")
          .is_none()
      );
    }
    let kdf_before = server.auth_stats().kdf_cnt;

    let reloaded_cfg = MailServerConfig {
      hostname: "reloaded.example".to_owned(),
      ..MailServerConfig::default()
    };
    server.reload_config(reloaded_cfg).expect("reload");

    // Backoff from 198.51.100.9 survives SIGHUP reload without running KDF.
    assert!(
      server
        .authenticate("198.51.100.9", "alice@alpha.example", b"alpha-secret")
        .await
        .expect("ip backed off after reload")
        .is_none()
    );
    assert_eq!(server.auth_stats().kdf_cnt, kdf_before);

    // Cross-IP isolation (ML14): IP-B (198.51.100.77) authenticating the SAME account
    // succeeds immediately without being locked out by IP-A's failure backoff.
    let from_ip_b = server
      .authenticate("198.51.100.77", "alice@alpha.example", b"alpha-secret")
      .await
      .expect("ip-b auth")
      .expect("ip-b must not be blocked by ip-a lockout");
    assert_eq!(from_ip_b.mailbox, "alice@alpha.example");
  }));
}

#[test]
fn gv6_34_slow_rate_and_case_variants_still_trigger_user_and_ip_lockout() {
  block_on(Box::pin(async {
    let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new()).expect("plane");
    let tid = TenantId::new(34).expect("tenant");
    let pool = plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("pool");
    let (domain, _) = plane
      .create_domain(tid, "example.com", 1, pool.pool_id, 1)
      .await
      .expect("domain");
    plane
      .verify_domain(tid, domain.domain_id, 2)
      .await
      .expect("verify");
    plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        local_part: "alice",
        password: b"pass-v1",
        principal_id: Some(1),
        storage_quota_byte: 1024 * 1024,
        now_ms: 3,
      })
      .await
      .expect("alice");
    plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        local_part: "victim2",
        password: b"pass-v2",
        principal_id: Some(2),
        storage_quota_byte: 1024 * 1024,
        now_ms: 3,
      })
      .await
      .expect("victim2");

    // 1. Slow brute force at 1100ms intervals across mixed-case & whitespace variants
    //    must accumulate in the normalized account bucket and lock out on the 6th attempt.
    let auth = AuthState::new(60_000, 16 * 1024).expect("auth");
    let variants = [
      "alice@example.com",
      "Alice@Example.COM",
      " ALICE@example.com ",
      "aLiCe@EXAMPLE.com",
      "alice@Example.Com",
    ];
    for (idx, user_variant) in variants.iter().enumerate() {
      let ts = 1_000_u64 + (idx as u64) * 1_100;
      assert!(
        auth
          .authenticate_at(&plane, "198.51.100.10", user_variant, b"wrong", ts)
          .await
          .expect("slow fail")
          .is_none()
      );
    }
    let kdf_after_5 = auth.stats().kdf_cnt;
    assert_eq!(kdf_after_5, u64::from(AUTH_FAIL_LIMIT));

    // 6th attempt within lockout window using canonical lowercase + right password must fail without KDF.
    assert!(
      auth
        .authenticate_at(
          &plane,
          "198.51.100.10",
          "alice@example.com",
          b"pass-v1",
          5_500
        )
        .await
        .expect("locked out")
        .is_none()
    );
    assert_eq!(auth.stats().kdf_cnt, kdf_after_5);

    // 2. Slow IP spray across 20 distinct mailboxes at 1100ms intervals must trigger IP lockout on 21st.
    for idx in 0..AUTH_IP_FAIL_LIMIT {
      let ts = 100_000_u64 + u64::from(idx) * 1_100;
      let target = format!("spray{idx}@example.com");
      assert!(
        auth
          .authenticate_at(&plane, "203.0.113.55", &target, b"wrong", ts)
          .await
          .expect("spray fail")
          .is_none()
      );
    }
    let kdf_before_ip_lock = auth.stats().kdf_cnt;
    let lock_ts = 100_000_u64 + u64::from(AUTH_IP_FAIL_LIMIT - 1) * 1_100 + 200;
    assert!(
      auth
        .authenticate_at(
          &plane,
          "203.0.113.55",
          "victim2@example.com",
          b"pass-v2",
          lock_ts
        )
        .await
        .expect("ip locked out")
        .is_none()
    );
    assert_eq!(auth.stats().kdf_cnt, kdf_before_ip_lock);

    // 3. Successful login clears normalized failure bucket even after mixed-case failures.
    let clean_auth = AuthState::new(60_000, 16 * 1024).expect("clean auth");
    for idx in 0..3_u64 {
      assert!(
        clean_auth
          .authenticate_at(
            &plane,
            "198.51.100.20",
            "ALICE@EXAMPLE.COM",
            b"wrong",
            1_000 + idx * 1_100
          )
          .await
          .expect("pre-clear fail")
          .is_none()
      );
    }
    let ok = clean_auth
      .authenticate_at(
        &plane,
        "198.51.100.20",
        "alice@example.com",
        b"pass-v1",
        5_000,
      )
      .await
      .expect("clear on ok")
      .expect("principal");
    assert_eq!(ok.mailbox, "alice@example.com");
    // Another 3 failures start from count=1 (< 5), not count=4.
    for idx in 0..3_u64 {
      assert!(
        clean_auth
          .authenticate_at(
            &plane,
            "198.51.100.20",
            "alice@example.com",
            b"wrong",
            6_000 + idx * 1_100
          )
          .await
          .expect("post-clear fail")
          .is_none()
      );
    }
    let still_open = clean_auth
      .authenticate_at(
        &plane,
        "198.51.100.20",
        "alice@example.com",
        b"pass-v1",
        9_500,
      )
      .await
      .expect("not locked after cleared count")
      .expect("principal 2");
    assert_eq!(still_open.mailbox, "alice@example.com");
  }));
}
