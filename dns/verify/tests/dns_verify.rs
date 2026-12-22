//! Integration tests for the domain verification and IPv6 patrol service.

use core::{
  future::Future,
  hint::spin_loop,
  task::{Context, Poll, Waker},
};
use std::{cell::RefCell, net::Ipv6Addr, rc::Rc};

use anydb_dns_verify::{
  DIAG_DKIM, DIAG_SPF, LookupSpi, NoopVerifyEmitter, VerifyConfig, VerifyReq, parse_verify_config,
  patrol_nodes, verify_domain,
};
use anydb_mail_core::{
  MailPlane, VERIFY_DEGRADED, VERIFY_SUSPENDED, VERIFY_VERIFIED, cname_slug, domain_global_key,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::KvStore;
use anydb_spi_type::{EngineId, TenantId};
use anydb_spi_tenant::{EventEmitSpi, EventStageReq, EventTxnSink, TriggerCtx};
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

type Record = (String, String, String);
type PairLi = Rc<RefCell<Vec<(String, String)>>>;
type AddrLi = Rc<RefCell<Vec<(String, Ipv6Addr)>>>;

#[derive(Clone, Default)]
struct FakeLookup {
  txt_li: PairLi,
  cname_li: PairLi,
  mx_li: PairLi,
  aaaa_li: AddrLi,
  ptr_li: PairLi,
  record_li: Rc<RefCell<Vec<Record>>>,
}

impl FakeLookup {
  fn new() -> Self {
    Self::default()
  }

  fn add_txt(&self, name: &str, value: &str) {
    self
      .txt_li
      .borrow_mut()
      .push((name.to_ascii_lowercase(), value.to_owned()));
  }

  fn set_txt(&self, name: &str, values: &[&str]) {
    let name = name.to_ascii_lowercase();
    self.txt_li.borrow_mut().retain(|(n, _)| n != &name);
    for value in values {
      self.add_txt(&name, value);
    }
  }

  fn add_cname(&self, name: &str, target: &str) {
    self
      .cname_li
      .borrow_mut()
      .push((name.to_ascii_lowercase(), target.to_owned()));
  }

  fn add_mx(&self, name: &str, exchange: &str) {
    self
      .mx_li
      .borrow_mut()
      .push((name.to_ascii_lowercase(), exchange.to_owned()));
  }

  fn add_aaaa(&self, name: &str, addr: Ipv6Addr) {
    self
      .aaaa_li
      .borrow_mut()
      .push((name.to_ascii_lowercase(), addr));
  }

  fn add_ptr(&self, name: &str, target: &str) {
    self
      .ptr_li
      .borrow_mut()
      .push((name.to_ascii_lowercase(), target.to_owned()));
  }

  fn clear_ptr(&self) {
    self.ptr_li.borrow_mut().clear();
  }

  fn remember(&self, name: &str, qtype: &str, value: &str) {
    self
      .record_li
      .borrow_mut()
      .push((name.to_owned(), qtype.to_owned(), value.to_owned()));
  }
}

impl LookupSpi for FakeLookup {
  async fn txt(&self, name: &str) -> Vec<String> {
    let name = name.to_ascii_lowercase();
    let out: Vec<String> = self
      .txt_li
      .borrow()
      .iter()
      .filter(|(n, _)| n == &name)
      .map(|(_, value)| value.clone())
      .collect();
    self.remember(&name, "TXT", &out.join("|"));
    out
  }

  async fn cname(&self, name: &str) -> Option<String> {
    let name = name.to_ascii_lowercase();
    self
      .cname_li
      .borrow()
      .iter()
      .find(|(n, _)| n == &name)
      .map(|(_, target)| target.clone())
  }

  async fn mx(&self, name: &str) -> Vec<String> {
    let name = name.to_ascii_lowercase();
    self
      .mx_li
      .borrow()
      .iter()
      .filter(|(n, _)| n == &name)
      .map(|(_, exchange)| exchange.clone())
      .collect()
  }

  async fn aaaa(&self, name: &str) -> Vec<Ipv6Addr> {
    let name = name.to_ascii_lowercase();
    self
      .aaaa_li
      .borrow()
      .iter()
      .filter(|(n, _)| n == &name)
      .map(|(_, addr)| *addr)
      .collect()
  }

  async fn ptr(&self, name: &str) -> Vec<String> {
    let name = name.to_ascii_lowercase();
    self
      .ptr_li
      .borrow()
      .iter()
      .filter(|(n, _)| n == &name)
      .map(|(_, target)| target.clone())
      .collect()
  }
}

#[derive(Clone, Default)]
struct RecordingEmitter {
  path_li: Rc<RefCell<Vec<String>>>,
}

impl EventEmitSpi for RecordingEmitter {
  type Err = String;

  fn has_rules(&self, _tenant_id: TenantId, _engine_id: EngineId, _is_sys: bool) -> bool {
    true
  }

  fn stage_in_txn<S: EventTxnSink>(
    &self,
    sink: &mut S,
    _ctx: &TriggerCtx,
    req: &EventStageReq<'_>,
  ) -> Result<usize, Self::Err> {
    let mut path_li = self.path_li.borrow_mut();
    path_li.push(req.input.source_path.clone());
    sink.put(
      format!("verify/event/{}", path_li.len()).into_bytes(),
      req.input.payload.clone(),
    );
    Ok(1)
  }
}

fn hex_lower(bytes: &[u8]) -> String {
  let mut out = String::with_capacity(bytes.len() * 2);
  for byte in bytes {
    out.push(char::from_digit(u32::from(byte >> 4), 16).expect("hex"));
    out.push(char::from_digit(u32::from(byte & 0x0f), 16).expect("hex"));
  }
  out
}

struct Fixture {
  plane: MailPlane<MemKvStore, MemObjStore>,
  tenant_id: TenantId,
  domain_id: u64,
  token_hex: String,
  lookup: FakeLookup,
}

async fn fixture() -> Fixture {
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
  let token_hex = hex_lower(&domain.verify_token);
  let slug = cname_slug(domain.domain_id);
  let lookup = FakeLookup::new();
  lookup.add_txt("_anydb-verify.example.com", &token_hex);
  lookup.add_txt("_spf.example.com", "v=spf1 -all");
  lookup.add_txt("_dmarc.example.com", "v=DMARC1; p=none");
  lookup.add_mx("example.com", "mx.example.com");
  lookup.add_cname(&format!("rp.{slug}.example.com"), "mail.example.com");
  let rotation = plane
    .dkim_begin_rotation(tenant_id, domain.domain_id, 10)
    .await
    .expect("rotation");
  let promoted = plane
    .dkim_promote(tenant_id, domain.domain_id, rotation.slot, 11)
    .await
    .expect("promote");
  let secret = plane
    .dkim_export_rsa_secret(tenant_id, domain.domain_id, promoted.slot)
    .await
    .expect("secret");
  let pq: [u8; anydb_mail_core::RSA_PQ_SECRET_LEN] = secret.try_into().expect("pq");
  let key = mail_auth_core::rsa_pq_from_bytes(&pq).expect("key");
  let txt = key.dkim_txt_value().expect("dkim txt");
  let selector = format!("s{}.{slug}.dkim.example.com", promoted.slot + 1);
  lookup.add_cname(&selector, "dkim-key.example.com");
  lookup.add_txt("dkim-key.example.com", &txt);
  Fixture {
    plane,
    tenant_id,
    domain_id: domain.domain_id,
    token_hex,
    lookup,
  }
}

#[test]
fn config_parse_and_defaults() {
  let cfg = parse_verify_config(
    "verified_recheck_ms: 1000\ndegraded_recheck_ms: 500\ngrace_ms: 100\nmax_fail_cnt: 2\nretry_backoff_ms:\n  - 10\n  - 20\n  - 30\nnode_host_li:\n  - 7\nnode_sample_cnt: 2\n",
  )
  .expect("parse");
  assert_eq!(cfg.verified_recheck_ms, 1000);
  assert_eq!(cfg.retry_backoff_ms, [10, 20, 30]);
  assert_eq!(cfg.max_fail_cnt, 2);
  assert_eq!(cfg.node_host_li, vec![7]);
  assert_eq!(cfg.node_sample_cnt, 2);
  assert!(parse_verify_config("max_fail_cnt: 0\n").is_err());
}

#[test]
fn ownership_cas_degraded_grace_suspend_and_recover_events() {
  block_on(async {
    let fx = fixture().await;
    let emitter = RecordingEmitter::default();
    let cfg = VerifyConfig {
      grace_ms: 1000,
      max_fail_cnt: 3,
      degraded_recheck_ms: 500,
      verified_recheck_ms: 6000,
      ..VerifyConfig::default()
    };
    let report = verify_domain(
      &fx.plane,
      &fx.lookup,
      &emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 100,
      },
    )
    .await
    .expect("verify");
    assert_eq!(report.check.verify_state, VERIFY_VERIFIED);
    assert!(report.check.send_gate_ok);
    assert!(report.check.ownership_ok);
    assert!(report.check.dkim_s1_ok);
    assert!(report.check.spf_ok);
    assert!(report.check.dmarc_ok);
    assert!(report.check.mx_ok);
    assert!(report.check.rp_ok);
    assert_eq!(report.check.next_check_ms, 6100);
    assert!(report.event_kind.is_none());
    assert!(
      fx.plane
        .store()
        .get(&domain_global_key("example.com"), None, None)
        .await
        .expect("global")
        .is_some()
    );
    assert!(fx.token_hex.len() == 32);

    fx.lookup.set_txt("dkim-key.example.com", &["v=DKIM1; p="]);
    let degraded = verify_domain(
      &fx.plane,
      &fx.lookup,
      &emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 200,
      },
    )
    .await
    .expect("degraded");
    assert_eq!(degraded.check.verify_state, VERIFY_DEGRADED);
    assert!(degraded.check.send_gate_ok);
    assert_eq!(degraded.check.grace_until_ms, 1200);
    assert_eq!(degraded.check.last_check_code & DIAG_DKIM, DIAG_DKIM);
    assert_eq!(degraded.event_kind, Some("dns_degraded"));

    let still_grace = verify_domain(
      &fx.plane,
      &fx.lookup,
      &emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 900,
      },
    )
    .await
    .expect("grace");
    assert_eq!(still_grace.check.verify_state, VERIFY_DEGRADED);
    assert!(still_grace.check.send_gate_ok);
    assert_eq!(still_grace.check.consecutive_fail_cnt, 2);

    let suspended = verify_domain(
      &fx.plane,
      &fx.lookup,
      &emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 1300,
      },
    )
    .await
    .expect("suspend");
    assert_eq!(suspended.check.verify_state, VERIFY_SUSPENDED);
    assert!(!suspended.check.send_gate_ok);
    assert_eq!(suspended.check.consecutive_fail_cnt, 3);
    assert_eq!(suspended.event_kind, Some("send_suspended"));

    let secret = fx
      .plane
      .dkim_export_rsa_secret(fx.tenant_id, fx.domain_id, 0)
      .await
      .expect("secret");
    let pq: [u8; anydb_mail_core::RSA_PQ_SECRET_LEN] = secret.try_into().expect("pq");
    let key = mail_auth_core::rsa_pq_from_bytes(&pq).expect("key");
    let txt = key.dkim_txt_value().expect("txt");
    fx.lookup.set_txt("dkim-key.example.com", &[&txt]);
    let recovered = verify_domain(
      &fx.plane,
      &fx.lookup,
      &emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 1400,
      },
    )
    .await
    .expect("recover");
    assert_eq!(recovered.check.verify_state, VERIFY_VERIFIED);
    assert!(recovered.check.send_gate_ok);
    assert_eq!(recovered.check.consecutive_fail_cnt, 0);
    assert_eq!(recovered.event_kind, Some("dns_recovered"));
    let path_li = emitter.path_li.borrow().clone();
    assert_eq!(
      path_li,
      vec![
        "sys/mail/example.com#dns_degraded".to_owned(),
        "sys/mail/example.com#send_suspended".to_owned(),
        "sys/mail/example.com#dns_recovered".to_owned(),
      ]
    );
    assert!(
      fx.plane
        .store()
        .get(b"verify/event/3", None, None)
        .await
        .expect("event")
        .is_some()
    );
  });
}

#[test]
fn spf_lookup_depth_over_ten_is_rejected() {
  block_on(async {
    let fx = fixture().await;
    fx.lookup.set_txt(
      "_spf.example.com",
      &["v=spf1 include:_spf0.example.com -all"],
    );
    for index in 0..11 {
      let value = format!("v=spf1 include:_spf{}.example.com -all", index + 1);
      fx.lookup
        .set_txt(&format!("_spf{index}.example.com"), &[&value]);
    }
    fx.lookup.set_txt("_spf11.example.com", &["v=spf1 -all"]);
    let report = verify_domain(
      &fx.plane,
      &fx.lookup,
      &NoopVerifyEmitter,
      &VerifyConfig::default(),
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 100,
      },
    )
    .await
    .expect("verify");
    assert_eq!(report.check.verify_state, anydb_mail_core::VERIFY_PENDING);
    assert_eq!(report.check.last_check_code & DIAG_SPF, DIAG_SPF);
    assert!(report.check.spf_lookup_cnt >= 10);
    assert!(!report.check.send_gate_ok);
    assert_eq!(
      report.check.next_check_ms,
      100 + VerifyConfig::default().retry_backoff_ms[0]
    );
    assert!(
      fx.plane
        .store()
        .get(&domain_global_key("example.com"), None, None)
        .await
        .expect("global")
        .is_some()
    );
  });
}

#[test]
fn node_patrol_updates_only_v6_ptr_ready() {
  block_on(async {
    let fx = fixture().await;
    let cfg = VerifyConfig {
      node_host_li: vec![1],
      node_sample_cnt: 2,
      ..VerifyConfig::default()
    };
    let report = verify_domain(
      &fx.plane,
      &fx.lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 100,
      },
    )
    .await
    .expect("verify");
    assert_eq!(report.check.verify_state, VERIFY_VERIFIED);
    let prefix = Prefix64::from_octets([0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 1]);
    let ip_cfg = anydb_mail_route::MailIpConfig {
      host_name: "c-us-01".to_owned(),
      weight: 100,
      pool_li: vec!["default".to_owned()],
      ipv4_li: vec![[198, 51, 100, 10]],
      ipv6_prefix_li: vec![anydb_mail_route::Ipv6PrefixCfg {
        prefix: [0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 1],
        prefix_len: 64,
        iface: "eth0".to_owned(),
        ip6_arpa_delegated: true,
        enable_ndppd: false,
      }],
    };
    anydb_mail_route::apply_ip_config(&fx.plane, TenantId::ROOT, 1, &ip_cfg, 1)
      .await
      .expect("apply");
    let mut addr_li = Vec::new();
    for sample in 0..2_u64 {
      let iid = v6pool::derive_iid(1, sample + 1);
      let addr = prefix.compose(iid);
      addr_li.push(addr);
      let mut buf = [0u8; v6pool::IP6_ARPA_MAX_LEN];
      let arpa = v6pool::encode_ip6_arpa(addr, &mut buf).to_owned();
      fx.lookup.add_ptr(&arpa, "ptr.example.com");
    }
    for addr in &addr_li {
      fx.lookup.add_aaaa("ptr.example.com", *addr);
    }
    let out = patrol_nodes(&fx.plane, &fx.lookup, &cfg, 200)
      .await
      .expect("patrol");
    assert_eq!(out, vec![(1, true)]);
    let health = fx
      .plane
      .get_host_health(TenantId::ROOT, 1)
      .await
      .expect("health")
      .expect("health exists");
    assert!(health.v6_ptr_ready);
    assert_eq!(health.last_ptr_check_ms, 200);

    fx.lookup.clear_ptr();
    let out = patrol_nodes(&fx.plane, &fx.lookup, &cfg, 300)
      .await
      .expect("patrol fail");
    assert_eq!(out, vec![(1, false)]);
    let health = fx
      .plane
      .get_host_health(TenantId::ROOT, 1)
      .await
      .expect("health")
      .expect("health exists");
    assert!(!health.v6_ptr_ready);
    let check = fx
      .plane
      .get_domain_check(fx.tenant_id, fx.domain_id)
      .await
      .expect("check")
      .expect("check exists");
    assert_eq!(check.verify_state, VERIFY_VERIFIED);
    assert!(check.send_gate_ok);
  });
}
