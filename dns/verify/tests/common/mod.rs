use core::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  hint::spin_loop,
  task::{Context, Poll, Waker},
};
use std::{borrow::Cow, net::Ipv6Addr, rc::Rc};

use anydb_dns_verify::{LookupSpi, MailVerifyCols};
use anydb_mock_kv::spi::MemKvStore;
use anydb_rel_sys::GLOBAL_NAME_SCHEMA;
use anydb_spi_kv::KvStore;
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoResult};
use anydb_spi_rel::{
  ColumnMeta, IndexMeta, RelRow, RelStaticTable, RelTxn, StaticTable, TableMeta, TableSchema,
};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{DatabaseId, EngineId, OrgId, SchemaId, SchemaVer, TenantId};
use anydb_store::KvRelEngine;
use rel_derive::RelTable;

pub fn block_on<F: Future>(fut: F) -> F::Output {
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
pub struct TestCnameBaseRow {
  pub base_id: u64,
  pub tenant_id: u64,
  pub base_domain_norm: String,
  pub scope: u8,
  pub is_root_ptr_base: bool,
  pub ns_verified: bool,
  pub created_ms: u64,
  pub updated_ms: u64,
}

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 32,
  name = "mail_domain",
  shard_by = "tenant_id",
  pk = "domain_id",
  cdc = "row"
)]
pub struct TestMailDomainRow {
  pub domain_id: u64,
  pub tenant_id: u64,
  pub domain_norm: String,
  pub cname_base_id: u64,
  pub verify_token: Vec<u8>,
  pub ipv4_pool_id: u64,
  pub preferred_host_id: Option<u64>,
  pub user_send_enabled: bool,
  pub user_recv_enabled: bool,
  pub daily_send_quota: u32,
  pub created_ms: u64,
  pub updated_ms: u64,
}

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 33,
  name = "mail_domain_check",
  shard_by = "tenant_id",
  pk = "domain_id",
  cdc = "none"
)]
pub struct TestDomainCheckRow {
  pub domain_id: u64,
  pub tenant_id: u64,
  pub verify_state: u8,
  pub send_gate_ok: bool,
  pub ownership_ok: bool,
  pub dkim_s1_ok: bool,
  pub dkim_s2_ok: bool,
  pub rp_ok: bool,
  pub spf_ok: bool,
  pub dmarc_ok: bool,
  pub mx_ok: bool,
  pub spf_lookup_cnt: u8,
  pub consecutive_fail_cnt: u16,
  pub grace_until_ms: u64,
  pub next_check_ms: u64,
  pub last_check_code: u16,
  pub last_check_ms: u64,
}

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 34,
  name = "mail_dkim_key",
  shard_by = "tenant_id",
  pk = ["domain_id", "slot"],
  cdc = "none"
)]
pub struct TestDkimKeyRow {
  pub domain_id: u64,
  pub slot: u8,
  pub tenant_id: u64,
  pub alg: u8,
  pub generation: u32,
  pub state: u8,
  pub enc_key_ver: u8,
  pub enc_secret: Vec<u8>,
  pub promoted_ms: u64,
  pub retire_until_ms: u64,
}

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 40,
  name = "mail_host_ip",
  shard_by = "tenant_id",
  pk = "host_id",
  cdc = "row"
)]
pub struct TestHostIpRow {
  pub host_id: u64,
  pub tenant_id: u64,
  pub host_name: String,
  pub role_mask: u16,
  pub ipv4_raw: Vec<u8>,
  pub v6_prefix: Option<Vec<u8>>,
  pub v6_ptr_delegated: bool,
  pub weight: u16,
  pub reported_ms: u64,
}

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 41,
  name = "mail_host_health",
  shard_by = "tenant_id",
  pk = "host_id",
  cdc = "row"
)]
pub struct TestHostHealthRow {
  pub host_id: u64,
  pub tenant_id: u64,
  pub health_state: u8,
  pub v6_egress_ok: bool,
  pub v6_ptr_ready: bool,
  pub last_heartbeat_ms: u64,
  pub last_self_check_ms: u64,
  pub last_ptr_check_ms: u64,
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

pub fn register_test_mail_schemas<S: KvStore + Clone>(engine: &KvRelEngine<S>) {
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

pub fn test_encrypt_dkim_rsa_secret(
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
pub struct FakeLookup {
  txt_li: PairLi,
  cname_li: PairLi,
  mx_li: PairLi,
  aaaa_li: AddrLi,
  ptr_li: PairLi,
  pub park_mx: Rc<Cell<bool>>,
  pub parked: Rc<Cell<bool>>,
}

impl FakeLookup {
  pub fn new() -> Self {
    Self::default()
  }

  pub fn add_txt(&self, name: &str, value: &str) {
    self
      .txt_li
      .borrow_mut()
      .push((name.to_ascii_lowercase(), value.to_owned()));
  }

  pub fn set_txt(&self, name: &str, values: &[&str]) {
    let name = name.to_ascii_lowercase();
    self.txt_li.borrow_mut().retain(|(n, _)| n != &name);
    for value in values {
      self.add_txt(&name, value);
    }
  }

  pub fn add_cname(&self, name: &str, target: &str) {
    self
      .cname_li
      .borrow_mut()
      .push((name.to_ascii_lowercase(), target.to_owned()));
  }

  pub fn add_mx(&self, name: &str, exchange: &str) {
    self
      .mx_li
      .borrow_mut()
      .push((name.to_ascii_lowercase(), exchange.to_owned()));
  }

  pub fn add_aaaa(&self, name: &str, addr: Ipv6Addr) {
    self
      .aaaa_li
      .borrow_mut()
      .push((name.to_ascii_lowercase(), addr));
  }

  pub fn add_ptr(&self, name: &str, target: &str) {
    self
      .ptr_li
      .borrow_mut()
      .push((name.to_ascii_lowercase(), target.to_owned()));
  }

  pub fn clear_ptr(&self) {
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
    if self.park_mx.replace(false) {
      self.parked.set(true);
      poll_fn(|_| Poll::<Vec<String>>::Pending).await
    } else {
      let name = name.to_ascii_lowercase();
      self
        .mx_li
        .borrow()
        .iter()
        .filter(|(n, _)| n == &name)
        .map(|(_, exchange)| exchange.clone())
        .collect()
    }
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
pub struct RecordingEmitter {
  pub path_li: Rc<RefCell<Vec<String>>>,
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

pub struct EpochBumpEmitter<E> {
  pub inner: E,
  pub kv: MemKvStore,
  pub bump_to: Cell<Option<u64>>,
}

impl<E: EventEmitSpi> EventEmitSpi for EpochBumpEmitter<E> {
  fn has_rules(&self, tenant_id: TenantId, engine_id: EngineId, is_sys: bool) -> bool {
    self.inner.has_rules(tenant_id, engine_id, is_sys)
  }

  fn stage_in_txn<S: EventTxnSink>(
    &self,
    sink: &mut S,
    ctx: &TriggerCtx,
    req: &EventStageReq<'_>,
  ) -> ProtoResult<usize> {
    let staged = self.inner.stage_in_txn(sink, ctx, req)?;
    if let Some(next_epoch) = self.bump_to.take() {
      self.kv.set_epoch(next_epoch);
    }
    Ok(staged)
  }
}

pub fn hex_lower(bytes: &[u8]) -> String {
  let mut out = String::with_capacity(bytes.len() * 2);
  for byte in bytes {
    out.push(char::from_digit(u32::from(byte >> 4), 16).expect("hex"));
    out.push(char::from_digit(u32::from(byte & 0x0f), 16).expect("hex"));
  }
  out
}

pub struct Fixture {
  pub kv: MemKvStore,
  pub rel: KvRelEngine<MemKvStore>,
  pub cols: MailVerifyCols,
  pub tenant_id: TenantId,
  pub domain_id: u64,
  pub token_hex: String,
  pub dkim_txt: String,
  pub lookup: FakeLookup,
}

pub async fn fixture() -> Fixture {
  let kv = MemKvStore::new();
  let rel = KvRelEngine::new(kv.clone());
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
    kv,
    rel,
    cols,
    tenant_id,
    domain_id,
    token_hex,
    dkim_txt,
    lookup,
  }
}
