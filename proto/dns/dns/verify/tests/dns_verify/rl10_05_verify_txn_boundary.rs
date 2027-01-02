use std::{cell::Cell, net::Ipv6Addr, rc::Rc};

use anydb_dns_verify::{
  DkimKeyring, DomainEventPayload, LookupSpi, MailVerifyCols, NoopVerifyEmitter, VerifyConfig,
  VerifyReq, patrol_nodes, verify_domain,
};
use anydb_mock_kv::spi::MemKvStore;
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{DatabaseId, DeadlineMs, Epoch, HlcTs, SchemaId, TenantId};
use anydb_store::KvRelEngine;
use byte_hex::encode_hex;
use v6pool::Prefix64;

use crate::common::{
  FakeLookup, TestDkimKeyRow, TestHostIpRow, TestMailDomainRow, block_on,
  register_test_mail_schemas,
};

#[derive(Clone)]
struct CountingKvStore {
  inner: MemKvStore,
  active_txn_cnt: Rc<Cell<usize>>,
}

impl CountingKvStore {
  fn new() -> Self {
    Self {
      inner: MemKvStore::new(),
      active_txn_cnt: Rc::new(Cell::new(0)),
    }
  }
}

struct CountingKvTxn<T> {
  inner: Option<T>,
  active_txn_cnt: Rc<Cell<usize>>,
}

impl<T> Drop for CountingKvTxn<T> {
  fn drop(&mut self) {
    if self.inner.is_some() {
      self
        .active_txn_cnt
        .set(self.active_txn_cnt.get().saturating_sub(1));
    }
  }
}

impl<T: KvTxn> KvTxn for CountingKvTxn<T> {
  fn start_ts(&self) -> HlcTs {
    self.inner.as_ref().expect("active txn").start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self
      .inner
      .as_ref()
      .expect("active txn")
      .get(key, deadline)
      .await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self
      .inner
      .as_ref()
      .expect("active txn")
      .batch_get(key_li, deadline)
      .await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self
      .inner
      .as_ref()
      .expect("active txn")
      .scan(range, deadline)
      .await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self
      .inner
      .as_ref()
      .expect("active txn")
      .scan_into(range, out, deadline)
      .await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.as_mut().expect("active txn").put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self
      .inner
      .as_mut()
      .expect("active txn")
      .put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.as_mut().expect("active txn").delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self
      .inner
      .as_mut()
      .expect("active txn")
      .delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self
      .inner
      .as_mut()
      .expect("active txn")
      .set_txn_source(txn_source)
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self
      .inner
      .as_mut()
      .expect("active txn")
      .lock_keys(key_li, mode, wait, deadline)
      .await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self
      .inner
      .as_mut()
      .expect("active txn")
      .unlock_keys(key_li)
      .await
  }

  async fn commit(
    mut self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    let inner = self.inner.take().expect("active txn");
    self
      .active_txn_cnt
      .set(self.active_txn_cnt.get().saturating_sub(1));
    inner.commit(fence_li, deadline).await
  }

  async fn rollback(mut self) -> KvResult<()> {
    let inner = self.inner.take().expect("active txn");
    self
      .active_txn_cnt
      .set(self.active_txn_cnt.get().saturating_sub(1));
    inner.rollback().await
  }
}

impl KvStore for CountingKvStore {
  type Txn = CountingKvTxn<<MemKvStore as KvStore>::Txn>;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    let inner = self.inner.begin(deadline).await?;
    self
      .active_txn_cnt
      .set(self.active_txn_cnt.get().saturating_add(1));
    Ok(CountingKvTxn {
      inner: Some(inner),
      active_txn_cnt: Rc::clone(&self.active_txn_cnt),
    })
  }
}

struct CheckingLookup {
  inner: FakeLookup,
  active_txn_cnt: Rc<Cell<usize>>,
  callback_cnt: Rc<Cell<usize>>,
}

impl CheckingLookup {
  fn assert_no_active_txn(&self, op: &str) {
    self.callback_cnt.set(self.callback_cnt.get() + 1);
    assert_eq!(
      self.active_txn_cnt.get(),
      0,
      "external DNS lookup `{op}` executed with active KV transaction"
    );
  }
}

impl LookupSpi for CheckingLookup {
  async fn txt(&self, name: &str) -> Vec<String> {
    self.assert_no_active_txn("txt");
    self.inner.txt(name).await
  }

  async fn cname(&self, name: &str) -> Option<String> {
    self.assert_no_active_txn("cname");
    self.inner.cname(name).await
  }

  async fn mx(&self, name: &str) -> Vec<String> {
    self.assert_no_active_txn("mx");
    self.inner.mx(name).await
  }

  async fn aaaa(&self, name: &str) -> Vec<Ipv6Addr> {
    self.assert_no_active_txn("aaaa");
    self.inner.aaaa(name).await
  }

  async fn ptr(&self, name: &str) -> Vec<String> {
    self.assert_no_active_txn("ptr");
    self.inner.ptr(name).await
  }
}

#[test]
fn rl10_05_external_dns_lookups_hold_zero_active_kv_transactions() {
  block_on(Box::pin(async {
    let kv = CountingKvStore::new();
    let rel = KvRelEngine::new(kv.clone());
    register_test_mail_schemas(&rel);
    let cols = MailVerifyCols::from_catalog(&rel).expect("cols");
    let tenant_id = TenantId::new(2).expect("tenant");
    let domain_id = 101_u64;
    let verify_token = vec![0xAB_u8; 16];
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
    let prefix = Prefix64::from_octets([0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 1]);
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
    txn.commit().await.expect("commit");
    assert_eq!(kv.active_txn_cnt.get(), 0);

    let fake = FakeLookup::new();
    fake.add_txt("_anydb-verify.example.com", &token_hex);
    fake.add_txt("_spf.example.com", "v=spf1 -all");
    fake.add_txt("_dmarc.example.com", "v=DMARC1; p=none");
    fake.add_mx("example.com", "mx.example.com");
    fake.add_cname("b.example.com", "mail.example.com");
    fake.add_cname("s1._domainkey.example.com", "dkim-key.example.com");
    fake.add_txt("dkim-key.example.com", &dkim_txt);
    let iid = v6pool::derive_iid(1, 1);
    let addr = prefix.compose(iid);
    let mut buf = [0u8; v6pool::IP6_ARPA_MAX_LEN];
    let arpa = v6pool::encode_ip6_arpa(addr, &mut buf).to_owned();
    fake.add_ptr(&arpa, "ptr.example.com");
    fake.add_aaaa("ptr.example.com", addr);

    let lookup = CheckingLookup {
      inner: fake,
      active_txn_cnt: Rc::clone(&kv.active_txn_cnt),
      callback_cnt: Rc::new(Cell::new(0)),
    };
    let cfg = VerifyConfig {
      node_host_li: vec![1],
      node_sample_cnt: 1,
      dkim_keyring: keyring,
      ..VerifyConfig::default()
    };

    let rep = verify_domain(
      &rel,
      &cols,
      &lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id,
        domain_id,
        now_ms: 100,
      },
    )
    .await
    .expect("verify_domain");
    assert_eq!(rep.check.last_check_code, 0);
    assert!(lookup.callback_cnt.get() >= 5);
    assert_eq!(kv.active_txn_cnt.get(), 0);

    let before_patrol = lookup.callback_cnt.get();
    let patrol = patrol_nodes(&rel, &cols, &lookup, &cfg, 200)
      .await
      .expect("patrol_nodes");
    assert_eq!(patrol, vec![(1, true)]);
    assert!(lookup.callback_cnt.get() > before_patrol);
    assert_eq!(kv.active_txn_cnt.get(), 0);
  }));
}

#[test]
fn rl10_05_domain_event_payload_encode_json_escapes_special_chars() {
  let payload = DomainEventPayload {
    tenant_id: 7,
    domain_id: 99,
    domain_norm: String::from("bad\"host\\name\nline"),
    event_kind: String::from("kind\"\\ctrl\t"),
    last_check_code: 3,
    grace_until_ms: 4_000,
    now_ms: 1_000,
  };
  let raw = payload.encode_json().expect("encode json");
  let text = String::from_utf8(raw).expect("valid utf8 json");
  assert!(text.contains("\"domain_norm\":\"bad\\\"host\\\\name\\nline\""));
  assert!(text.contains("\"event_kind\":\"kind\\\"\\\\ctrl\\t\""));
}
