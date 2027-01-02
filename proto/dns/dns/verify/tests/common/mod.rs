mod schema;

use core::{
  cell::{Cell, RefCell},
  future::poll_fn,
  task::Poll,
};
use std::{net::Ipv6Addr, rc::Rc};

use anydb_dns_verify::{DkimKeyring, LookupSpi, MailVerifyCols};
use anydb_mock_kv::spi::MemKvStore;
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoResult};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{DatabaseId, EngineId, SchemaId, TenantId};
use anydb_store::KvRelEngine;
use byte_hex::encode_hex;
pub use schema::{
  TestCnameBaseRow, TestDkimKeyRow, TestDkimKeyRowKey, TestDomainCheckRow, TestDomainCheckRowKey,
  TestHostHealthRow, TestHostHealthRowKey, TestHostIpRow, TestMailDomainRow, TestMailDomainRowKey,
  TestVerifyQueueRow, block_on, register_test_mail_schemas,
};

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
  pub transient_err: Rc<Cell<bool>>,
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
  fn clear_transient_err(&self) {
    let _ = self;
  }

  fn take_transient_err(&self) -> bool {
    self.transient_err.get()
  }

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
    path_li.push(req.input.source_path.to_owned());
    sink.put(
      format!("verify/event/{}", path_li.len()).into_bytes(),
      req.input.payload.to_vec(),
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

pub struct Fixture {
  pub kv: MemKvStore,
  pub rel: KvRelEngine<MemKvStore>,
  pub cols: MailVerifyCols,
  pub keyring: DkimKeyring,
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
  let token_hex = encode_hex(&verify_token);

  let rsa = mail_auth_core::RsaKeyPair::generate().expect("rsa");
  let seed_rsa = rsa.to_pq_bytes().expect("pq");
  let dkim_txt = rsa.dkim_txt_value().expect("txt");
  let keyring = DkimKeyring::with_key(1, [0x66_u8; 32]);
  let aad = mail_auth_core::dkim_aad(tenant_id.get(), domain_id, 0, 1, 1);
  let enc_secret =
    anydb_dns_core::seal_dkim_secret(&keyring, tenant_id.get(), 0, 1, &aad, &seed_rsa)
      .expect("seal");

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
      bind_mode: 3,
      dns_manage_mode: 1,
      default_forward_base_id: 0,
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

  let lookup = FakeLookup::new();
  lookup.add_txt("_anydb-verify.example.com", &token_hex);
  lookup.add_txt("_spf.example.com", "v=spf1 -all");
  lookup.add_txt("_dmarc.example.com", "v=DMARC1; p=none");
  lookup.add_mx("example.com", "mx.example.com");
  lookup.add_cname("b.example.com", "mail.example.com");
  lookup.add_cname("s1._domainkey.example.com", "dkim-key.example.com");
  lookup.add_txt("dkim-key.example.com", &dkim_txt);

  Fixture {
    kv,
    rel,
    cols,
    keyring,
    tenant_id,
    domain_id,
    token_hex,
    dkim_txt,
    lookup,
  }
}
