//! Regression tests for `RL10_08`: `MailSourcePicker` cancellation/concurrency
//! safety, exact `(domain_norm, ip)` cache keys, and outcome error tracking.

use core::{
  future::Future,
  hint::spin_loop,
  net::IpAddr,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{net::SocketAddr, rc::Rc};

use anydb_mail_core::{
  DkimKeyring, MailPlane, SCOPE_PLATFORM_DEFAULT, V6_ACTIVE, V6_RETIRED, V6LeaseRecord,
};
use anydb_mail_route::{Ipv6PrefixCfg, MailIpConfig, apply_ip_config, complete_recovery};
use anydb_mail_server::{MailSourcePicker, SrcIpBounceReq};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_rel::{RelKey, RelRow, RelTxn, ShardKey};
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};
use hio_conn::{DialContext, DialOutcome, SourceIpPickerSpi};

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

async fn setup_hosts(plane: &MailPlane<MemKvStore, MemObjStore>, tid: TenantId) -> (u64, u64, u64) {
  let base = plane
    .create_cname_base(
      TenantId::ROOT,
      "mail.base.test",
      SCOPE_PLATFORM_DEFAULT,
      true,
      1,
    )
    .await
    .expect("base");
  let pool = plane
    .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
    .await
    .expect("pool");
  let (domain, _) = plane
    .create_domain(tid, "alpha.example", base.base_id, pool.pool_id, 2)
    .await
    .expect("alpha domain");
  plane
    .verify_domain(tid, domain.domain_id, 3)
    .await
    .expect("verify alpha");

  let cfg_h1 = MailIpConfig {
    host_name: "mx1".to_owned(),
    weight: 100,
    warmup_started_ms: None,
    pool_li: vec!["default".to_owned()],
    ipv4_li: vec![[198, 51, 100, 1]],
    ipv6_prefix_li: vec![Ipv6PrefixCfg {
      prefix: [0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 1],
      prefix_len: 64,
      iface: "eth0".to_owned(),
      ip6_arpa_delegated: true,
      enable_ndppd: false,
    }],
  };
  let cfg_h2 = MailIpConfig {
    host_name: "mx2".to_owned(),
    weight: 1,
    warmup_started_ms: None,
    pool_li: vec!["default".to_owned()],
    ipv4_li: vec![[198, 51, 100, 2]],
    ipv6_prefix_li: vec![Ipv6PrefixCfg {
      prefix: [0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 2],
      prefix_len: 64,
      iface: "eth0".to_owned(),
      ip6_arpa_delegated: true,
      enable_ndppd: false,
    }],
  };
  apply_ip_config(plane, TenantId::ROOT, 1, &cfg_h1, 10)
    .await
    .expect("apply h1");
  complete_recovery(plane, TenantId::ROOT, 1, true, true, 11)
    .await
    .expect("online h1");
  apply_ip_config(plane, TenantId::ROOT, 2, &cfg_h2, 10)
    .await
    .expect("apply h2");
  complete_recovery(plane, TenantId::ROOT, 2, true, true, 11)
    .await
    .expect("online h2");
  (base.base_id, pool.pool_id, domain.domain_id)
}

fn prefix_tag(ip: IpAddr) -> u16 {
  match ip {
    IpAddr::V6(v6) => v6.segments()[3],
    IpAddr::V4(_) => 0,
  }
}

#[test]
fn rl10_08_cancel_and_concurrent_picks_preserve_warmup_and_error_reporting() {
  block_on(async {
    let kv = MemKvStore::new();
    let plane = Rc::new(
      MailPlane::new(kv.clone(), MemObjStore::new())
        .expect("plane")
        .with_dkim_keyring(DkimKeyring::with_key(1, [0x21_u8; 32])),
    );
    let tid_a = TenantId::new(10).expect("tid a");
    let tid_b = TenantId::new(11).expect("tid b");
    let (base_id, pool_id, alpha_id) = setup_hosts(&plane, tid_a).await;

    let (beta_dom, _) = plane
      .create_domain(tid_b, "beta.example", base_id, pool_id, 2)
      .await
      .expect("beta domain");
    plane
      .verify_domain(tid_b, beta_dom.domain_id, 3)
      .await
      .expect("verify beta");

    let picker = MailSourcePicker::new(Rc::clone(&plane));
    let now_ms = anydb_mail_core::current_ms();
    picker.register_warmup(1, now_ms);

    let target = SocketAddr::from(([0x20, 0x01, 0x0d, 0xb8, 0, 0, 9, 9], 25));
    let ctx_alpha = DialContext {
      target_host: "mx.remote.test",
      target_addr: target,
      sender_domain: "alpha.example",
      attempt: 0,
    };

    // Exhaust day-0 warmup cap (100 sends) on host 1 across one full WRR cycle (100:1);
    // once host 1 hits 100 sends, every subsequent pick must switch to host 2.
    let mut host1_picks = 0_u32;
    for _ in 0..101 {
      let picked = picker
        .pick_source(&ctx_alpha)
        .await
        .expect("warmup pick")
        .expect("some ip");
      if prefix_tag(picked) == 1 {
        host1_picks += 1;
      }
    }
    assert_eq!(host1_picks, 100);
    let switched = picker
      .pick_source(&ctx_alpha)
      .await
      .expect("post-cap pick")
      .expect("host 2");
    assert_eq!(prefix_tag(switched), 2);

    // Concurrent pick_source futures serialize via LocalRouterMutex without losing warmup caps.
    let (res_a, res_b) = {
      let mut f1 = pin!(picker.pick_source(&ctx_alpha));
      let mut f2 = pin!(picker.pick_source(&ctx_alpha));
      let mut cx = Context::from_waker(Waker::noop());
      let mut out_a = None;
      let mut out_b = None;
      while out_a.is_none() || out_b.is_none() {
        if out_a.is_none()
          && let Poll::Ready(res) = f1.as_mut().poll(&mut cx)
        {
          out_a = Some(res);
        }
        if out_b.is_none()
          && let Poll::Ready(res) = f2.as_mut().poll(&mut cx)
        {
          out_b = Some(res);
        }
      }
      (out_a.expect("a"), out_b.expect("b"))
    };
    let ip_a = res_a.expect("concurrent a").expect("ip a");
    let ip_b = res_b.expect("concurrent b").expect("ip b");
    assert_eq!(prefix_tag(ip_a), 2);
    assert_eq!(prefix_tag(ip_b), 2);

    // Exact (domain_norm, ip) lookup isolates per-tenant leases and surfaces outcome commit errors.
    let beta_ctx = DialContext {
      sender_domain: "beta.example",
      ..ctx_alpha
    };
    let ip_beta = picker
      .pick_source(&beta_ctx)
      .await
      .expect("beta pick")
      .expect("beta ip");
    assert_ne!(ip_beta, ip_a);
    let _ = picker
      .report_bounce_for_src_ip(&SrcIpBounceReq {
        sender_domain: "alpha.example",
        src_ip: ip_a,
        smtp_code: Some(550),
        enhanced_code: Some("5.7.25"),
        diagnostic: "reverse DNS verification failed",
        now_ms: now_ms + 50,
      })
      .await
      .expect("bounce report");
    let lease_alpha = plane
      .get_v6_lease(tid_a, alpha_id, 2)
      .await
      .expect("lease a")
      .expect("alpha host 2 lease");
    assert_eq!(lease_alpha.state, V6_RETIRED);
    let lease_beta = plane
      .get_v6_lease(tid_b, beta_dom.domain_id, 2)
      .await
      .expect("lease b")
      .expect("beta host 2 lease");
    assert_eq!(lease_beta.state, V6_ACTIVE);

    // Remove beta's V6LeaseRecord so report_outcome fails persistence and records error diagnostics.
    {
      let lease_key = lease_beta.key();
      let mut txn = plane
        .rel()
        .begin(
          tid_b,
          DatabaseId::new(1),
          SchemaId::new(1),
          V6LeaseRecord::TABLE,
        )
        .await
        .expect("begin lease remove");
      txn
        .delete(
          V6LeaseRecord::TABLE,
          &ShardKey::from_u64(tid_b.get()),
          &lease_key.to_handle(),
        )
        .await
        .expect("delete lease");
      txn.commit().await.expect("commit lease remove");
    }
    picker
      .report_outcome(&beta_ctx, Some(ip_beta), DialOutcome::Timeout)
      .await;
    assert_eq!(picker.outcome_err_cnt(), 1);
    let diag = picker.last_outcome_err().expect("outcome error recorded");
    assert!(diag.contains("beta.example"));
  });
}
