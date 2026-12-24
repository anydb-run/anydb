//! Integration tests for `AuthState` bounded S3-FIFO epoch and failure tables.

use core::{
  future::Future,
  hint::spin_loop,
  task::{Context, Poll, Waker},
};

use anydb_mail_core::{CreateAccountReq, MailPlane};
use anydb_mail_server::{AUTH_FAIL_LIMIT, AuthState, MailServer, MailServerConfig};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_type::TenantId;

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

#[test]
fn fail_backoff_blocks_after_limit_without_invoking_kdf_and_survives_flood() {
  block_on(async {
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
  });
}

#[test]
fn epoch_invalidation_blocks_stale_hits_after_100k_evictions() {
  block_on(async {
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

    let server = MailServer::new(plane, MailServerConfig::default());
    let first = server
      .authenticate("mail.example.com", "alice@example.com", b"pass-v1")
      .await
      .expect("auth")
      .expect("principal");
    assert_eq!(first.account_id, account.account_id);
    assert_eq!(server.auth_stats().cache_miss_cnt, 1);

    // Hit cache before invalidation.
    assert!(
      server
        .authenticate("mail.example.com", "alice@example.com", b"pass-v1")
        .await
        .expect("auth")
        .is_some()
    );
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
    assert!(
      server
        .authenticate("mail.example.com", "alice@example.com", b"pass-v2")
        .await
        .expect("new pw")
        .is_some()
    );
  });
}
