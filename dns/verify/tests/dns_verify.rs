//! Integration tests for the domain verification and IPv6 patrol service.

use core::{
  future::Future,
  hint::spin_loop,
  task::{Context, Poll, Waker},
};
use std::{borrow::Cow, cell::RefCell, net::Ipv6Addr, rc::Rc};

use anydb_dns_verify::{
  DIAG_DKIM, DIAG_SPF, LookupSpi, MailVerifyCols, NoopVerifyEmitter, VERIFY_DEGRADED,
  VERIFY_PENDING, VERIFY_SUSPENDED, VERIFY_VERIFIED, VerifyConfig, VerifyDomainCheck, VerifyReq,
  parse_verify_config, patrol_nodes, verify_domain,
};
use anydb_mock_kv::spi::MemKvStore;
use anydb_rel_sys::{GLOBAL_NAME_SCHEMA, GlobalNameRow, GlobalNameRowKey};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoResult};
use anydb_spi_rel::{
  ColumnMeta, IndexMeta, RelRow, RelStaticTable, RelTxn, StaticTable, TableMeta, TableSchema,
};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{DatabaseId, EngineId, OrgId, SchemaId, SchemaVer, TenantId};
use anydb_store::KvRelEngine;
use rel_derive::RelTable;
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

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 18,
  name = "mail_cname_base",
  shard_by = "tenant_id",
  pk = "base_id",
  cdc = "row"
)]
struct TestCnameBaseRow {
  base_id: u64,
  tenant_id: u64,
  base_domain_norm: String,
  scope: u8,
  is_root_ptr_base: bool,
  ns_verified: bool,
  created_ms: u64,
  updated_ms: u64,
}

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 32,
  name = "mail_domain",
  shard_by = "tenant_id",
  pk = "domain_id",
  cdc = "row"
)]
struct TestMailDomainRow {
  domain_id: u64,
  tenant_id: u64,
  domain_norm: String,
  cname_base_id: u64,
  verify_token: Vec<u8>,
  ipv4_pool_id: u64,
  preferred_host_id: Option<u64>,
  user_send_enabled: bool,
  user_recv_enabled: bool,
  daily_send_quota: u32,
  created_ms: u64,
  updated_ms: u64,
}

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 33,
  name = "mail_domain_check",
  shard_by = "tenant_id",
  pk = "domain_id",
  cdc = "none"
)]
struct TestDomainCheckRow {
  domain_id: u64,
  tenant_id: u64,
  verify_state: u8,
  send_gate_ok: bool,
  ownership_ok: bool,
  dkim_s1_ok: bool,
  dkim_s2_ok: bool,
  rp_ok: bool,
  spf_ok: bool,
  dmarc_ok: bool,
  mx_ok: bool,
  spf_lookup_cnt: u8,
  consecutive_fail_cnt: u16,
  grace_until_ms: u64,
  next_check_ms: u64,
  last_check_code: u16,
  last_check_ms: u64,
}

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 34,
  name = "mail_dkim_key",
  shard_by = "tenant_id",
  pk = ["domain_id", "slot"],
  cdc = "none"
)]
struct TestDkimKeyRow {
  domain_id: u64,
  slot: u8,
  tenant_id: u64,
  alg: u8,
  generation: u32,
  state: u8,
  enc_key_ver: u8,
  enc_secret: Vec<u8>,
  promoted_ms: u64,
  retire_until_ms: u64,
}

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 40,
  name = "mail_host_ip",
  shard_by = "tenant_id",
  pk = "host_id",
  cdc = "row"
)]
struct TestHostIpRow {
  host_id: u64,
  tenant_id: u64,
  host_name: String,
  role_mask: u16,
  ipv4_raw: Vec<u8>,
  v6_prefix: Option<Vec<u8>>,
  v6_ptr_delegated: bool,
  weight: u16,
  reported_ms: u64,
}

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 41,
  name = "mail_host_health",
  shard_by = "tenant_id",
  pk = "host_id",
  cdc = "row"
)]
struct TestHostHealthRow {
  host_id: u64,
  tenant_id: u64,
  health_state: u8,
  v6_egress_ok: bool,
  v6_ptr_ready: bool,
  last_heartbeat_ms: u64,
  last_self_check_ms: u64,
  last_ptr_check_ms: u64,
}

fn schema_to_table_meta(schema: &TableSchema) -> TableMeta {
  let column_li = schema
    .col_li
    .iter()
    .map(|col| {
      let mut meta = ColumnMeta::new(col.col_id, Cow::Borrowed(col.name), col.ty);
      meta.not_null = col.not_null;
      meta
    })
    .collect();
  let index_li = schema
    .index_li
    .iter()
    .map(|idx| {
      IndexMeta::new(idx.index_id, idx.name, idx.key_col_li.to_vec()).with_unique(idx.unique)
    })
    .collect();
  TableMeta {
    org_id: OrgId::new(0),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: schema.table_id,
    name: schema.name.to_owned(),
    kind: schema.kind,
    version: SchemaVer::new(1),
    handle: schema.handle.to_handle_layout(),
    shard_by: schema.shard_by.to_vec(),
    colocation_group: None,
    column_li,
    index_li,
    partition: None,
    rls: false,
    force_rls: false,
  }
}

fn register_test_mail_schemas(engine: &KvRelEngine<MemKvStore>) {
  const CNAME_BASE_SCHEMA: TableSchema = TestCnameBaseRow::SCHEMA;
  const MAIL_DOMAIN_SCHEMA: TableSchema = TestMailDomainRow::SCHEMA;
  const DOMAIN_CHECK_SCHEMA: TableSchema = TestDomainCheckRow::SCHEMA;
  const DKIM_KEY_SCHEMA: TableSchema = TestDkimKeyRow::SCHEMA;
  const HOST_IP_SCHEMA: TableSchema = TestHostIpRow::SCHEMA;
  const HOST_HEALTH_SCHEMA: TableSchema = TestHostHealthRow::SCHEMA;
  let schema_li: [&'static TableSchema; 7] = [
    &GLOBAL_NAME_SCHEMA,
    &CNAME_BASE_SCHEMA,
    &MAIL_DOMAIN_SCHEMA,
    &DOMAIN_CHECK_SCHEMA,
    &DKIM_KEY_SCHEMA,
    &HOST_IP_SCHEMA,
    &HOST_HEALTH_SCHEMA,
  ];
  for schema in schema_li {
    engine.register_static_table(schema);
    engine.register_table(schema_to_table_meta(schema));
  }
}

fn test_encrypt_dkim_rsa_secret(
  tenant_id: u64,
  domain_id: u64,
  slot: u8,
  generation: u32,
  enc_key_ver: u8,
  plain: &[u8],
) -> Vec<u8> {
  let mut aad = Vec::with_capacity(22);
  aad.extend_from_slice(&tenant_id.to_be_bytes());
  aad.extend_from_slice(&domain_id.to_be_bytes());
  aad.push(slot);
  aad.extend_from_slice(&generation.to_be_bytes());
  aad.push(enc_key_ver);

  let mut seed_input = b"anydb/mail/dkim/seed/v1".to_vec();
  seed_input.extend_from_slice(&aad);
  let key_seed = ihash::hash256(&seed_input);
  let nonce = [7u8; 12];

  let mut cipher = plain.to_vec();
  let mut counter = 0u64;
  let mut offset = 0usize;
  while offset < cipher.len() {
    let mut stream_in = b"anydb/mail/dkim/stream/v1".to_vec();
    stream_in.extend_from_slice(&key_seed);
    stream_in.extend_from_slice(&nonce);
    stream_in.extend_from_slice(&aad);
    stream_in.extend_from_slice(&counter.to_be_bytes());
    let block = ihash::hash256(&stream_in);
    let take = (cipher.len() - offset).min(block.len());
    for (dst, src) in cipher[offset..offset + take]
      .iter_mut()
      .zip(block[..take].iter())
    {
      *dst ^= *src;
    }
    offset += take;
    counter += 1;
  }

  let mut auth_in = b"anydb/mail/dkim/auth/v1".to_vec();
  auth_in.extend_from_slice(&key_seed);
  auth_in.extend_from_slice(&nonce);
  auth_in.extend_from_slice(&aad);
  auth_in.extend_from_slice(&cipher);
  let digest = ihash::hash256(&auth_in);

  let mut out = Vec::with_capacity(nonce.len() + cipher.len() + 16);
  out.extend_from_slice(&nonce);
  out.extend_from_slice(&cipher);
  out.extend_from_slice(&digest[..16]);
  out
}

type PairLi = Rc<RefCell<Vec<(String, String)>>>;
type AddrLi = Rc<RefCell<Vec<(String, Ipv6Addr)>>>;

#[derive(Clone, Default)]
struct FakeLookup {
  txt_li: PairLi,
  cname_li: PairLi,
  mx_li: PairLi,
  aaaa_li: AddrLi,
  ptr_li: PairLi,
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
}

impl LookupSpi for FakeLookup {
  async fn txt(&self, name: &str) -> Vec<String> {
    let name = name.to_ascii_lowercase();
    self
      .txt_li
      .borrow()
      .iter()
      .filter(|(n, _)| n == &name)
      .map(|(_, value)| value.clone())
      .collect()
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
  fn has_rules(&self, _tenant_id: TenantId, _engine_id: EngineId, _is_sys: bool) -> bool {
    true
  }

  fn stage_in_txn<S: EventTxnSink>(
    &self,
    sink: &mut S,
    _ctx: &TriggerCtx,
    req: &EventStageReq<'_>,
  ) -> ProtoResult<usize> {
    let mut path_li = self.path_li.borrow_mut();
    path_li.push(req.input.source_path.clone());
    sink.put(
      format!("verify/event/{}", path_li.len()).into_bytes(),
      req.input.payload.clone(),
    )?;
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
  rel: KvRelEngine<MemKvStore>,
  cols: MailVerifyCols,
  tenant_id: TenantId,
  domain_id: u64,
  token_hex: String,
  dkim_txt: String,
  lookup: FakeLookup,
}

async fn fixture() -> Fixture {
  let rel = KvRelEngine::new(MemKvStore::new());
  register_test_mail_schemas(&rel);
  let cols = MailVerifyCols::from_catalog(&rel).expect("cols");
  let tenant_id = TenantId::new(2).expect("tenant");
  let domain_id = 101u64;
  let verify_token = vec![0xABu8; 16];
  let token_hex = hex_lower(&verify_token);

  let rsa = mail_auth_core::RsaKeyPair::generate().expect("rsa");
  let seed_rsa = rsa.to_pq_bytes().expect("pq");
  let dkim_txt = rsa.dkim_txt_value().expect("txt");
  let enc_secret = test_encrypt_dkim_rsa_secret(tenant_id.get(), domain_id, 0, 1, 1, &seed_rsa);

  let mut txn = rel
    .begin(
      tenant_id,
      DatabaseId::new(1),
      SchemaId::new(1),
      TestMailDomainRow::TABLE,
    )
    .await
    .expect("begin");
  TestMailDomainRow::put(
    &mut txn,
    &TestMailDomainRow {
      domain_id,
      tenant_id: tenant_id.get(),
      domain_norm: "example.com".to_owned(),
      cname_base_id: 0,
      verify_token,
      ipv4_pool_id: 1,
      preferred_host_id: None,
      user_send_enabled: true,
      user_recv_enabled: true,
      daily_send_quota: 1000,
      created_ms: 1,
      updated_ms: 1,
    },
  )
  .await
  .expect("put domain");
  TestDkimKeyRow::put(
    &mut txn,
    &TestDkimKeyRow {
      domain_id,
      slot: 0,
      tenant_id: tenant_id.get(),
      alg: 1,
      generation: 1,
      state: 2,
      enc_key_ver: 1,
      enc_secret,
      promoted_ms: 11,
      retire_until_ms: 0,
    },
  )
  .await
  .expect("put dkim");
  txn.commit().await.expect("commit");

  let slug = format!("c{domain_id:x}");
  let lookup = FakeLookup::new();
  lookup.add_txt("_anydb-verify.example.com", &token_hex);
  lookup.add_txt("_spf.example.com", "v=spf1 -all");
  lookup.add_txt("_dmarc.example.com", "v=DMARC1; p=none");
  lookup.add_mx("example.com", "mx.example.com");
  lookup.add_cname(&format!("rp.{slug}.example.com"), "mail.example.com");
  let selector = format!("s1.{slug}.dkim.example.com");
  lookup.add_cname(&selector, "dkim-key.example.com");
  lookup.add_txt("dkim-key.example.com", &dkim_txt);

  Fixture {
    rel,
    cols,
    tenant_id,
    domain_id,
    token_hex,
    dkim_txt,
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
      &fx.rel,
      &fx.cols,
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

    let check_txn = fx
      .rel
      .begin(
        fx.tenant_id,
        DatabaseId::new(1),
        SchemaId::new(1),
        GlobalNameRow::TABLE,
      )
      .await
      .expect("begin global check");
    let global = GlobalNameRow::get(
      &check_txn,
      &GlobalNameRowKey {
        kind: 1,
        engine_id: EngineId::MAIL.get(),
        name: "example.com".to_owned(),
      },
    )
    .await
    .expect("global")
    .expect("global exists");
    assert_eq!(global.tenant_id, fx.tenant_id.get());
    assert_eq!(global.subject_id, fx.domain_id);
    assert_eq!(fx.token_hex.len(), 32);

    fx.lookup.set_txt("dkim-key.example.com", &["v=DKIM1; p="]);
    let degraded = verify_domain(
      &fx.rel,
      &fx.cols,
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
      &fx.rel,
      &fx.cols,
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
      &fx.rel,
      &fx.cols,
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

    fx.lookup.set_txt("dkim-key.example.com", &[&fx.dkim_txt]);
    let recovered = verify_domain(
      &fx.rel,
      &fx.cols,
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
    use anydb_spi_kv::KvStore;
    assert!(
      fx.rel
        .kv()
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
      &fx.rel,
      &fx.cols,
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
    assert_eq!(report.check.verify_state, VERIFY_PENDING);
    assert_eq!(report.check.last_check_code & DIAG_SPF, DIAG_SPF);
    assert!(report.check.spf_lookup_cnt >= 10);
    assert!(!report.check.send_gate_ok);
    assert_eq!(
      report.check.next_check_ms,
      100 + VerifyConfig::default().retry_backoff_ms[0]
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
      &fx.rel,
      &fx.cols,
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
    let mut txn = fx
      .rel
      .begin(
        TenantId::ROOT,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestHostIpRow::TABLE,
      )
      .await
      .expect("begin host");
    TestHostIpRow::put(
      &mut txn,
      &TestHostIpRow {
        host_id: 1,
        tenant_id: TenantId::ROOT.get(),
        host_name: "c-us-01".to_owned(),
        role_mask: 0b11,
        ipv4_raw: vec![198, 51, 100, 10],
        v6_prefix: Some(prefix.octets().to_vec()),
        v6_ptr_delegated: true,
        weight: 100,
        reported_ms: 1,
      },
    )
    .await
    .expect("put host");
    txn.commit().await.expect("commit host");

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

    let out = patrol_nodes(&fx.rel, &fx.cols, &fx.lookup, &cfg, 200)
      .await
      .expect("patrol");
    assert_eq!(out, vec![(1, true)]);

    let rtxn = fx
      .rel
      .begin(
        TenantId::ROOT,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestHostHealthRow::TABLE,
      )
      .await
      .expect("read health");
    let health = TestHostHealthRow::get(
      &rtxn,
      &TestHostHealthRowKey {
        tenant_id: TenantId::ROOT.get(),
        host_id: 1,
      },
    )
    .await
    .expect("health")
    .expect("health exists");
    assert!(health.v6_ptr_ready);
    assert_eq!(health.last_ptr_check_ms, 200);
    drop(rtxn);

    fx.lookup.clear_ptr();
    let out = patrol_nodes(&fx.rel, &fx.cols, &fx.lookup, &cfg, 300)
      .await
      .expect("patrol fail");
    assert_eq!(out, vec![(1, false)]);

    let rtxn = fx
      .rel
      .begin(
        TenantId::ROOT,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestHostHealthRow::TABLE,
      )
      .await
      .expect("read health 2");
    let health = TestHostHealthRow::get(
      &rtxn,
      &TestHostHealthRowKey {
        tenant_id: TenantId::ROOT.get(),
        host_id: 1,
      },
    )
    .await
    .expect("health")
    .expect("health exists");
    assert!(!health.v6_ptr_ready);
    drop(rtxn);

    let ctxn = fx
      .rel
      .begin(
        fx.tenant_id,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestDomainCheckRow::TABLE,
      )
      .await
      .expect("read check");
    let check = TestDomainCheckRow::get(
      &ctxn,
      &TestDomainCheckRowKey {
        tenant_id: fx.tenant_id.get(),
        domain_id: fx.domain_id,
      },
    )
    .await
      .expect("check")
      .expect("check exists");
    assert_eq!(check.verify_state, VERIFY_VERIFIED);
    assert!(check.send_gate_ok);
    let _: VerifyDomainCheck = VerifyDomainCheck {
      domain_id: check.domain_id,
      ..VerifyDomainCheck::default()
    };
  });
}
