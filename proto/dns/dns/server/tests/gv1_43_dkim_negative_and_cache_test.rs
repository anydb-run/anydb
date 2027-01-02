//! `GV1_43` regression tests: zero cluster-wide shard scan on missing DKIM selectors,
//! bounded negative caching, RDATA-weighted cache eviction, and incremental gen bounds.

use core::{cell::Cell, future::Future, net::SocketAddr};
use std::rc::Rc;

use anydb_dns_core::{
  DnsPlane, GLOBAL_NAME_KIND_MAIL_DOMAIN, GLOBAL_NAME_KIND_MAIL_DOMAIN_ID, RecordReq,
  dkim_key_handle, register_dns_schemas, seal_dkim_secret,
};
use anydb_dns_server::{AuthorityService, DkimKeyring, DnsServerConfig, MailDynamic, NoDynamic};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{
  CdcCursor, CdcEvent, CdcOp, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvPair, KvResult,
  KvStore, KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond,
  WriteItem,
};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTable, RelTxn, ShardKey, StaticTable, TableSchema};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, DeadlineMs, EngineId, Epoch, SchemaId, TenantId, cname_slug};
use anydb_store::KvRelEngine;
use dns_wire::{QType, RCode, RData, encode_txt};
use hio_dns::{DnsQuery, DnsZoneSpi};
use hio_exec::Executor;
use hio_mock::MockDriver;
use hio_trait::DriverCfg;
use hlc_clock::HlcTs;
use mail_auth_core::{RsaKeyPair, dkim_aad};
use rel_derive::RelTable;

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
  pk = ["kind", "engine_id", "name"],
  cdc = "row"
)]
struct TestGlobalNameRow {
  pub kind: u8,
  pub engine_id: u16,
  pub name: String,
  pub tenant_id: u64,
  pub subject_id: u64,
}

fn block_on<F: Future>(fut: F) -> F::Output {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec: Executor<MockDriver, Rc<MockDriver>> = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(fut)
}

fn query<'a>(name: &'a str, qtype: QType) -> DnsQuery<'a> {
  DnsQuery {
    name_norm: name,
    qname_raw: name,
    qtype,
    client: SocketAddr::from(([127, 0, 0, 1], 53002)),
    is_tcp: false,
  }
}

#[derive(Clone)]
struct CountingKv {
  inner: MemKvStore,
  raw_scan_cnt: Rc<Cell<usize>>,
  begin_cnt: Rc<Cell<usize>>,
}

impl CountingKv {
  fn new(inner: MemKvStore) -> Self {
    Self {
      inner,
      raw_scan_cnt: Rc::new(Cell::new(0)),
      begin_cnt: Rc::new(Cell::new(0)),
    }
  }

  fn reset_counters(&self) {
    self.raw_scan_cnt.set(0);
    self.begin_cnt.set(0);
  }
}

struct CountingTxn {
  inner: <MemKvStore as KvStore>::Txn,
}

impl KvTxn for CountingTxn {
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

impl KvStore for CountingKv {
  type Txn = CountingTxn;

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
    self.raw_scan_cnt.set(self.raw_scan_cnt.get() + 1);
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.raw_scan_cnt.set(self.raw_scan_cnt.get() + 1);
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
    self.begin_cnt.set(self.begin_cnt.get() + 1);
    Ok(CountingTxn {
      inner: self.inner.begin(deadline).await?,
    })
  }
}

impl CdcSource for CountingKv {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, deadline).await
  }
}

fn register_all(rel: &KvRelEngine<CountingKv>) {
  register_dns_schemas(rel);
  const MAIL_DOMAIN_SCHEMA: TableSchema = TestMailDomainRow::SCHEMA;
  const DKIM_KEY_SCHEMA: TableSchema = TestDkimKeyRow::SCHEMA;
  const HOST_IP_SCHEMA: TableSchema = TestHostIpRow::SCHEMA;
  const CNAME_BASE_SCHEMA: TableSchema = TestCnameBaseRow::SCHEMA;
  for schema in [
    &MAIL_DOMAIN_SCHEMA,
    &DKIM_KEY_SCHEMA,
    &HOST_IP_SCHEMA,
    &CNAME_BASE_SCHEMA,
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
fn missing_dkim_selectors_never_scan_cluster_and_hit_negative_cache() {
  block_on(Box::pin(async {
    let raw_kv = MemKvStore::new();
    let counting_kv = CountingKv::new(raw_kv.clone());
    let mail_rel = KvRelEngine::new(counting_kv.clone());
    register_all(&mail_rel);

    // Populate 32 unrelated tenant shards in KV to ensure any cluster scan would trigger.
    for tid in 10_u64..42 {
      let tenant = TenantId::new(tid).expect("tenant");
      let mut txn = mail_rel
        .begin(
          tenant,
          DatabaseId::new(1),
          SchemaId::new(1),
          TestMailDomainRow::TABLE,
        )
        .await
        .expect("begin seed");
      TestMailDomainRow::put(
        &mut txn,
        &TestMailDomainRow {
          domain_id: 10_000 + tid,
          tenant_id: tid,
          domain_norm: format!("t{tid}.example"),
          cname_base_id: 0,
          verify_token: vec![1_u8; 16],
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
      txn.commit().await.expect("commit seed");
    }

    let dns = DnsPlane::new(counting_kv.clone()).expect("dns");
    dns
      .create_zone(TenantId::ROOT, "base.example", false, 6)
      .await
      .expect("base zone");
    let keyring = DkimKeyring::with_key(1, [0x44_u8; 32]);
    let dynamic = MailDynamic::new(mail_rel.clone(), "base.example")
      .expect("dynamic")
      .with_dkim_keyring(keyring.clone());
    let service = AuthorityService::new(dns, dynamic, DnsServerConfig::default());

    // Warm the zone SOA lookup once, then reset counters.
    let miss_0 = service
      .lookup(&query("s1.c2a.dkim.base.example", QType::Txt))
      .await
      .expect("miss 0");
    assert_eq!(miss_0.rcode, RCode::NxDomain);
    counting_kv.reset_counters();

    // 1. Stress 128 distinct random missing selectors: 0 cluster-wide KV scans!
    for id in 50_000_u64..50_128 {
      let slug = cname_slug(id);
      let owner = format!("s1.{slug}.dkim.base.example");
      let rep = service
        .lookup(&query(&owner, QType::Txt))
        .await
        .expect("missing dkim");
      assert_eq!(rep.rcode, RCode::NxDomain);
    }
    assert_eq!(
      counting_kv.raw_scan_cnt.get(),
      0,
      "missing DKIM lookup must never perform full-cluster scans"
    );

    // 2. Repeated queries for a missing selector bypass both authority miss path and DKIM probes.
    let repeat_owner = format!("s1.{}.dkim.base.example", cname_slug(50_001));
    let before_begins = counting_kv.begin_cnt.get();
    for _ in 0..8 {
      let rep = service
        .lookup(&query(&repeat_owner, QType::Txt))
        .await
        .expect("repeat missing dkim");
      assert_eq!(rep.rcode, RCode::NxDomain);
    }
    assert_eq!(counting_kv.begin_cnt.get(), before_begins);

    // 3. Probing `MailDynamic` directly with a different qtype hits its internal TTL negative cache
    //    without opening any new KV transactions on `mail_domain` / `global_name`.
    let before_direct = counting_kv.begin_cnt.get();
    let probe = service
      .lookup(&query(&repeat_owner, QType::A))
      .await
      .expect("diff qtype");
    assert_eq!(probe.rcode, RCode::NxDomain);
    // The negative cache is checked before tenant probing, so only the explicit record
    // read opens a transaction while find_zone, apex SOA and global_name lookups are skipped.
    assert_eq!(counting_kv.begin_cnt.get(), before_direct + 1);
    assert_eq!(counting_kv.raw_scan_cnt.get(), 0);

    // 4. Registering the domain via global_name + CDC event invalidates the negative cache.
    let owner_t = TenantId::new(15).expect("tenant 15");
    let dom_id = 50_001_u64;
    let rsa = RsaKeyPair::generate().expect("rsa");
    let exp = rsa.dkim_txt_value().expect("txt");
    let aad = dkim_aad(owner_t.get(), dom_id, 0, 1, 1);
    let sec = seal_dkim_secret(
      &keyring,
      owner_t.get(),
      0,
      1,
      &aad,
      &rsa.to_pq_bytes().expect("pq"),
    )
    .expect("seal");
    let mut txn = mail_rel
      .begin(
        owner_t,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestMailDomainRow::TABLE,
      )
      .await
      .expect("begin write");
    TestMailDomainRow::put(
      &mut txn,
      &TestMailDomainRow {
        domain_id: dom_id,
        tenant_id: owner_t.get(),
        domain_norm: "new-cust.example".to_owned(),
        cname_base_id: 21,
        verify_token: vec![2_u8; 16],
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
        domain_id: dom_id,
        slot: 0,
        tenant_id: owner_t.get(),
        alg: 1,
        generation: 1,
        state: 2,
        enc_key_ver: 1,
        enc_secret: sec,
        promoted_ms: 10,
        retire_until_ms: 0,
      },
    )
    .await
    .expect("put dkim");
    txn.commit().await.expect("commit write");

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
        name: "new-cust.example".to_owned(),
        tenant_id: owner_t.get(),
        subject_id: dom_id,
      },
    )
    .await
    .expect("put global name");
    TestGlobalNameRow::put(
      &mut gtxn,
      &TestGlobalNameRow {
        kind: GLOBAL_NAME_KIND_MAIL_DOMAIN_ID,
        engine_id: EngineId::MAIL.get(),
        name: cname_slug(dom_id),
        tenant_id: owner_t.get(),
        subject_id: dom_id,
      },
    )
    .await
    .expect("put global slug");
    gtxn.commit().await.expect("commit global");

    let mut rtxn = mail_rel
      .begin(
        TenantId::ROOT,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestCnameBaseRow::TABLE,
      )
      .await
      .expect("begin base");
    TestCnameBaseRow::put(
      &mut rtxn,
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
    rtxn.commit().await.expect("commit base");

    // A real DKIM row key must invalidate the bounded negative cache.
    let dkim_key = mail_rel
      .table_handle(sys_table_id::MAIL_DKIM_KEY)
      .expect("table handle")
      .row_key(
        &ShardKey::from_u64(owner_t.get()),
        &dkim_key_handle(dom_id, 0),
      )
      .expect("row_key")
      .into_vec();
    assert!(
      service.apply_cdc_event(&CdcEvent {
        start_ts: HlcTs::new(100, 0),
        commit_ts: HlcTs::new(100, 0),
        seq: 1,
        txn_source: 0,
        op: CdcOp::Put,
        key: dkim_key,
        val: None,
      }),
      "DKIM row CDC event must clear the dynamic negative cache"
    );

    // ANY was not cached as NXDOMAIN earlier, so it reaches the dynamic provider and
    // proves the negative cache was cleared by resolving the synthesized TXT record.
    let recovered = service
      .lookup(&query(&repeat_owner, QType::Any))
      .await
      .expect("recovered dkim");
    assert_eq!(recovered.rcode, RCode::NoError);
    assert_eq!(recovered.answer_li.len(), 1);
    assert!(
      matches!(&recovered.answer_li[0].rdata, RData::Txt(data) if String::from_utf8_lossy(data) == exp),
      "recovered DKIM answer must contain the real synthesized TXT record"
    );
    assert_eq!(
      counting_kv.raw_scan_cnt.get(),
      0,
      "CDC event path must not trigger scans"
    );
  }));
}

#[test]
fn authority_cache_accounts_for_rdata_weight() {
  block_on(Box::pin(async {
    let plane = DnsPlane::new(MemKvStore::new()).expect("plane");
    let t = TenantId::new(7).expect("tenant");
    let zone = plane
      .create_zone(t, "weight.example", false, 1)
      .await
      .expect("zone");

    let big_txt = "x".repeat(900);
    // The 2-arg API appends encoded TXT segments into the caller-owned buffer.
    let mut txt_wire = Vec::new();
    encode_txt(big_txt.as_bytes(), &mut txt_wire).expect("encode txt");
    for name in ["a.weight.example", "b.weight.example", "c.weight.example"] {
      plane
        .put_record(&RecordReq {
          tenant_id: t,
          zone_id: zone.zone_id,
          owner_name: name,
          rtype: 16,
          ttl: 300,
          rdata_wire: &txt_wire,
          now_ms: 2,
        })
        .await
        .expect("put big txt");
    }

    // Small cache budget (1500 bytes): if RDATA (~900B) were ignored, all 3 entries (~180B each)
    // would fit simultaneously; with RDATA weight, at most 1-2 fit and older ones are evicted.
    let cfg = DnsServerConfig {
      cache_max_byte: 1500,
      ..DnsServerConfig::default()
    };
    let service = AuthorityService::new(plane, NoDynamic, cfg);

    let _ = service
      .lookup(&query("a.weight.example", QType::Txt))
      .await
      .expect("a");
    let _ = service
      .lookup(&query("b.weight.example", QType::Txt))
      .await
      .expect("b");
    let _ = service
      .lookup(&query("c.weight.example", QType::Txt))
      .await
      .expect("c");

    let hits_before = service.cache_stats().hit_cnt;
    let _ = service
      .lookup(&query("a.weight.example", QType::Txt))
      .await
      .expect("a again");
    assert_eq!(
      service.cache_stats().hit_cnt,
      hits_before,
      "a.weight.example should have been evicted under RDATA byte weight"
    );
  }));
}
