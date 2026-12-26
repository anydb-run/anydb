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
  jittered_backoff_ms, parse_enhanced_code, rollup_provider, should_cooldown_v6, should_retire_v6,
  warmup_daily_cap,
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

#[path = "mail_route_ml/part1.rs"]
mod part1;
#[path = "mail_route_ml/part2.rs"]
mod part2;
