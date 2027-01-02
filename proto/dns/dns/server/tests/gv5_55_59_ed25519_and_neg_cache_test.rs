//! Regression tests for `GV5_55` (Ed25519 DKIM synthesis in `MailDynamic`)
//! and `GV5_59` (per-domain negative DKIM cache invalidation and monotonic TTL).

use core::{cell::Cell, future::Future, net::SocketAddr};
use std::rc::Rc;

use anydb_dns_core::{
  DKIM_ACTIVE, DKIM_ALG_ED25519, DnsPlane, GLOBAL_NAME_KIND_MAIL_DOMAIN,
  GLOBAL_NAME_KIND_MAIL_DOMAIN_ID, dkim_key_handle, register_dns_schemas, seal_dkim_secret,
};
use anydb_dns_server::{AuthorityService, DnsServerConfig, MailDynamic};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{
  CdcCursor, CdcEvent, CdcOp, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvPair, KvResult,
  KvStore, KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond,
  WriteItem,
};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTable, RelTxn, ShardKey, StaticTable, TableSchema};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{
  DatabaseId, DeadlineMs, EngineId, Epoch, HlcTs, SchemaId, TenantId, cname_slug,
};
use anydb_store::KvRelEngine;
use dns_wire::{QType, RCode, RData};
use hio_dns::{DnsQuery, DnsZoneSpi};
use hio_exec::Executor;
use hio_mock::MockDriver;
use hio_trait::DriverCfg;
use mail_auth_core::{DkimKeyring, dkim_aad, ed25519_from_seed};
use rel_derive::RelTable;

fn block_on<F: Future>(fut: F) -> F::Output {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec: Executor<MockDriver, Rc<MockDriver>> = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(fut)
}

fn query(name: &str, qtype: QType) -> DnsQuery<'_> {
  DnsQuery {
    name_norm: name,
    qname_raw: name,
    qtype,
    client: SocketAddr::from(([127, 0, 0, 1], 5300)),
    is_tcp: false,
  }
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
  id = 34,
  name = "mail_dkim_key",
  shard_by = "tenant_id",
  pk = ["domain_id", "slot"],
  cdc = "none"
)]
struct TestDkimKeyRow {
  pub domain_id: u64,
  pub slot: u8,
  pub tenant_id: u64,
  pub alg: u8,
  pub generation: u32,
  pub state: u8,
  pub enc_key_ver: u32,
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
struct TestHostIpRow {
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
  id = 18,
  name = "mail_cname_base",
  shard_by = "tenant_id",
  pk = "base_id",
  cdc = "row"
)]
struct TestCnameBaseRow {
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
  id = 252,
  name = "global_name",
  shard_by = "",
  pk = ["kind", "engine_id", "name"],
  cdc = "none"
)]
struct TestGlobalNameRow {
  pub kind: u8,
  pub engine_id: u16,
  pub name: String,
  pub tenant_id: u64,
  pub subject_id: u64,
}

#[derive(Clone)]
struct BeginCountKv {
  inner: MemKvStore,
  begins: Rc<Cell<usize>>,
}

impl BeginCountKv {
  fn new(inner: MemKvStore) -> Self {
    Self {
      inner,
      begins: Rc::new(Cell::new(0)),
    }
  }
}

struct BeginCountTxn<T> {
  inner: T,
}

impl<T: KvTxn> KvTxn for BeginCountTxn<T> {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for BeginCountKv {
  type Txn = BeginCountTxn<<MemKvStore as KvStore>::Txn>;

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
    self.begins.set(self.begins.get() + 1);
    Ok(BeginCountTxn {
      inner: self.inner.begin(deadline).await?,
    })
  }
}

impl CdcSource for BeginCountKv {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, deadline).await
  }
}

fn register_all(rel: &KvRelEngine<BeginCountKv>) {
  register_dns_schemas(rel);
  const MAIL_DOMAIN_SCHEMA: TableSchema = TestMailDomainRow::SCHEMA;
  const DKIM_KEY_SCHEMA: TableSchema = TestDkimKeyRow::SCHEMA;
  const HOST_IP_SCHEMA: TableSchema = TestHostIpRow::SCHEMA;
  const CNAME_BASE_SCHEMA: TableSchema = TestCnameBaseRow::SCHEMA;
  const GLOBAL_SCHEMA: TableSchema = TestGlobalNameRow::SCHEMA;
  for schema in [
    &MAIL_DOMAIN_SCHEMA,
    &DKIM_KEY_SCHEMA,
    &HOST_IP_SCHEMA,
    &CNAME_BASE_SCHEMA,
    &GLOBAL_SCHEMA,
  ] {
    rel.register_static_table(schema);
    rel.register_table(
      schema
        .to_table_meta()
        .with_db_schema(DatabaseId::new(1), SchemaId::new(1)),
    );
  }
}

#[test]
fn gv5_55_and_gv5_59_ed25519_dkim_synth_and_per_domain_neg_invalidation() {
  block_on(Box::pin(async {
    let kv = BeginCountKv::new(MemKvStore::new());
    let mail_rel = KvRelEngine::new(kv.clone());
    register_all(&mail_rel);

    let dns = DnsPlane::new(kv.clone()).expect("dns");
    dns
      .create_zone(TenantId::ROOT, "base.example", false, 1)
      .await
      .expect("base zone");

    let keyring = DkimKeyring::with_key(1, [0x55_u8; 32]);
    let dynamic = MailDynamic::new(mail_rel.clone(), "base.example")
      .expect("dynamic")
      .with_dkim_keyring(keyring.clone());
    let service = AuthorityService::new(dns, dynamic, DnsServerConfig::default());

    let dom_a = 60_001_u64;
    let dom_b = 60_002_u64;
    let owner_a = format!("s1.{}.dkim.base.example", cname_slug(dom_a));
    let owner_b = format!("s1.{}.dkim.base.example", cname_slug(dom_b));

    // Populate negative cache for both missing domains.
    assert_eq!(
      service
        .lookup(&query(&owner_a, QType::Txt))
        .await
        .expect("miss a")
        .rcode,
      RCode::NxDomain
    );
    assert_eq!(
      service
        .lookup(&query(&owner_b, QType::Txt))
        .await
        .expect("miss b")
        .rcode,
      RCode::NxDomain
    );

    // Seed dom_a with an active Ed25519 DKIM key.
    let owner_t = TenantId::new(22).expect("tenant 22");
    let seed = [0x31_u8; 32];
    let expected_txt = ed25519_from_seed(&seed).dkim_txt_value();
    let aad = dkim_aad(owner_t.get(), dom_a, 0, 1, 1);
    let enc_secret =
      seal_dkim_secret(&keyring, owner_t.get(), 0, 1, &aad, &seed).expect("seal ed25519");

    let mut txn = mail_rel
      .begin(
        owner_t,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestMailDomainRow::TABLE,
      )
      .await
      .expect("begin domain");
    TestMailDomainRow::put(
      &mut txn,
      &TestMailDomainRow {
        domain_id: dom_a,
        tenant_id: owner_t.get(),
        domain_norm: "ed25519-cust.example".to_owned(),
        cname_base_id: 21,
        verify_token: vec![1_u8; 16],
        ipv4_pool_id: 1,
        preferred_host_id: None,
        user_send_enabled: true,
        user_recv_enabled: true,
        daily_send_quota: 1000,
        created_ms: 2,
        updated_ms: 2,
      },
    )
    .await
    .expect("put domain");
    TestDkimKeyRow::put(
      &mut txn,
      &TestDkimKeyRow {
        domain_id: dom_a,
        slot: 0,
        tenant_id: owner_t.get(),
        alg: DKIM_ALG_ED25519,
        generation: 1,
        state: DKIM_ACTIVE,
        enc_key_ver: 1,
        enc_secret,
        promoted_ms: 10,
        retire_until_ms: 0,
      },
    )
    .await
    .expect("put dkim");
    txn.commit().await.expect("commit domain");

    let mut gtxn = mail_rel
      .begin(
        TenantId::ROOT,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestGlobalNameRow::TABLE,
      )
      .await
      .expect("begin global");
    TestGlobalNameRow::put(
      &mut gtxn,
      &TestGlobalNameRow {
        kind: GLOBAL_NAME_KIND_MAIL_DOMAIN,
        engine_id: EngineId::MAIL.get(),
        name: "ed25519-cust.example".to_owned(),
        tenant_id: owner_t.get(),
        subject_id: dom_a,
      },
    )
    .await
    .expect("put global name");
    TestGlobalNameRow::put(
      &mut gtxn,
      &TestGlobalNameRow {
        kind: GLOBAL_NAME_KIND_MAIL_DOMAIN_ID,
        engine_id: EngineId::MAIL.get(),
        name: cname_slug(dom_a),
        tenant_id: owner_t.get(),
        subject_id: dom_a,
      },
    )
    .await
    .expect("put global slug");
    gtxn.commit().await.expect("commit global");

    let mut btxn = mail_rel
      .begin(
        TenantId::ROOT,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestCnameBaseRow::TABLE,
      )
      .await
      .expect("begin base");
    TestCnameBaseRow::put(
      &mut btxn,
      &TestCnameBaseRow {
        base_id: 21,
        tenant_id: TenantId::ROOT.get(),
        base_domain_norm: "base.example".to_owned(),
        scope: 1,
        is_root_ptr_base: false,
        ns_verified: true,
        created_ms: 2,
        updated_ms: 2,
      },
    )
    .await
    .expect("put base");
    btxn.commit().await.expect("commit base");

    // Invalidate ONLY dom_a via CDC event.
    let dkim_key = mail_rel
      .table_handle(sys_table_id::MAIL_DKIM_KEY)
      .expect("table handle")
      .row_key(
        &ShardKey::from_u64(owner_t.get()),
        &dkim_key_handle(dom_a, 0),
      )
      .expect("row_key")
      .into_vec();
    assert!(service.apply_cdc_event(&CdcEvent {
      start_ts: HlcTs::new(100, 0),
      commit_ts: HlcTs::new(100, 0),
      seq: 1,
      txn_source: 0,
      op: CdcOp::Put,
      key: dkim_key,
      val: None,
    }));

    // 1. dom_a now synthesizes the exact Ed25519 DKIM TXT record.
    let rep_a = service
      .lookup(&query(&owner_a, QType::Any))
      .await
      .expect("ed25519 lookup");
    assert_eq!(rep_a.rcode, RCode::NoError);
    assert_eq!(rep_a.answer_li.len(), 1);
    assert!(
      matches!(&rep_a.answer_li[0].rdata, RData::Txt(data) if String::from_utf8_lossy(data) == expected_txt),
      "expected Ed25519 TXT {expected_txt}, got {:?}",
      rep_a.answer_li
    );

    // 2. dom_b's negative cache entry MUST survive dom_a's invalidation:
    //    querying dom_b with QType::A bypasses the authority TXT cache and hits `neg_dkim_cache`
    //    inside MailDynamic without opening global_name / mail_domain transactions (only 1 begin
    //    for the explicit record lookup).
    let begins_before = kv.begins.get();
    let rep_b = service
      .lookup(&query(&owner_b, QType::A))
      .await
      .expect("miss b A");
    assert_eq!(rep_b.rcode, RCode::NxDomain);
    assert_eq!(
      kv.begins.get(),
      begins_before + 1,
      "dom_b negative cache entry must not be wiped by dom_a invalidation"
    );
  }));
}
