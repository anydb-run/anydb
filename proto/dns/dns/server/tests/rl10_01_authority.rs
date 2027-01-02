//! RL10_01 regression tests: authoritative NODATA vs NXDOMAIN, single find_zone
//! per cache miss, bounded generation invalidation, and CNAME target invalidation.

use core::future::Future;
use std::{cell::Cell, net::SocketAddr, rc::Rc};

use anydb_dns_core::{DnsPlane, RecordReq, encode_name_wire};
use anydb_dns_server::{AuthorityService, DnsServerConfig, NoDynamic, parse_dns_config, soa_rdata};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, TenantId};
use dns_wire::{QType, RCode, RData};
use hio_dns::{DnsQuery, DnsZoneSpi};
use hio_exec::Executor;
use hio_mock::MockDriver;
use hio_trait::DriverCfg;
use hlc_clock::HlcTs;

fn block_on<F: Future>(fut: F) -> F::Output {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec: Executor<MockDriver, Rc<MockDriver>> = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(fut)
}

fn tenant(raw: u64) -> TenantId {
  TenantId::new(raw).expect("tenant")
}

fn query<'a>(name: &'a str, qtype: QType) -> DnsQuery<'a> {
  DnsQuery {
    name_norm: name,
    qname_raw: name,
    qtype,
    client: SocketAddr::from(([127, 0, 0, 1], 53001)),
    is_tcp: false,
  }
}

#[derive(Clone)]
struct CountingKvStore {
  inner: MemKvStore,
  zone_probe_cnt: Rc<Cell<usize>>,
}

impl CountingKvStore {
  fn new() -> Self {
    Self {
      inner: MemKvStore::new(),
      zone_probe_cnt: Rc::new(Cell::new(0)),
    }
  }

  fn reset_zone_probes(&self) {
    self.zone_probe_cnt.set(0);
  }

  fn zone_probes(&self) -> usize {
    self.zone_probe_cnt.get()
  }
}

struct CountingTxn {
  inner: <MemKvStore as KvStore>::Txn,
  zone_probe_cnt: Rc<Cell<usize>>,
}

impl KvTxn for CountingTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    if key
      .windows(b"single.example".len())
      .any(|w| w == b"single.example")
    {
      self.zone_probe_cnt.set(self.zone_probe_cnt.get() + 1);
    }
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

impl KvStore for CountingKvStore {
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
    Ok(CountingTxn {
      inner,
      zone_probe_cnt: Rc::clone(&self.zone_probe_cnt),
    })
  }
}

#[test]
fn rl10_01_nodata_for_existing_owner_other_types_vs_nxdomain() {
  block_on(Box::pin(async {
    let cfg = parse_dns_config("soa_minimum: 90\n").expect("cfg");
    let plane = DnsPlane::new(MemKvStore::new()).expect("plane");
    let t = tenant(2);
    let zone = plane
      .create_zone(t, "nodata.example", false, 1)
      .await
      .expect("zone");
    plane
      .put_record(&RecordReq {
        tenant_id: t,
        zone_id: zone.zone_id,
        owner_name: "host.nodata.example",
        rtype: 1,
        ttl: 60,
        rdata_wire: &[198, 51, 100, 12],
        now_ms: 2,
      })
      .await
      .expect("a record");
    let soa_wire = soa_rdata(&cfg.soa).expect("soa wire");
    plane
      .put_record(&RecordReq {
        tenant_id: t,
        zone_id: zone.zone_id,
        owner_name: "nodata.example",
        rtype: 6,
        ttl: 60,
        rdata_wire: &soa_wire,
        now_ms: 3,
      })
      .await
      .expect("soa record");

    let service = AuthorityService::new(plane, NoDynamic, cfg);

    // Owner has only A record: AAAA and TXT must return NOERROR + SOA (NODATA).
    for qt in [QType::Aaaa, QType::Txt] {
      let rep = service
        .lookup(&query("host.nodata.example", qt))
        .await
        .expect("nodata lookup");
      assert_eq!(rep.rcode, RCode::NoError);
      assert!(rep.authoritative);
      assert!(rep.answer_li.is_empty());
      assert_eq!(rep.authority_li.len(), 1);
      assert!(matches!(rep.authority_li[0].rdata, RData::Soa { .. }));
    }

    // Non-existent owner inside the zone still returns NXDOMAIN + SOA.
    let nx = service
      .lookup(&query("absent.nodata.example", QType::A))
      .await
      .expect("nx lookup");
    assert_eq!(nx.rcode, RCode::NxDomain);
    assert!(nx.authoritative);
    assert!(nx.answer_li.is_empty());
    assert_eq!(nx.authority_li.len(), 1);
    assert!(matches!(nx.authority_li[0].rdata, RData::Soa { .. }));
  }));
}

#[test]
fn rl10_01_single_find_zone_per_cache_miss() {
  block_on(Box::pin(async {
    let store = CountingKvStore::new();
    let plane = DnsPlane::new(store.clone()).expect("plane");
    let t = tenant(5);
    let zone = plane
      .create_zone(t, "single.example", false, 1)
      .await
      .expect("zone");
    plane
      .put_record(&RecordReq {
        tenant_id: t,
        zone_id: zone.zone_id,
        owner_name: "www.single.example",
        rtype: 1,
        ttl: 60,
        rdata_wire: &[198, 51, 100, 42],
        now_ms: 2,
      })
      .await
      .expect("record");

    let service = AuthorityService::new(plane, NoDynamic, DnsServerConfig::default());
    store.reset_zone_probes();
    let rep = service
      .lookup(&query("www.single.example", QType::A))
      .await
      .expect("lookup");
    assert_eq!(rep.rcode, RCode::NoError);
    assert_eq!(rep.answer_li.len(), 1);
    // Single find_zone path checks "www.single.example" (miss) and "single.example" (hit) = 2.
    assert_eq!(store.zone_probes(), 2);
  }));
}

#[test]
fn rl10_01_cname_target_invalidation_refreshes_cached_alias() {
  block_on(Box::pin(async {
    let plane = DnsPlane::new(MemKvStore::new()).expect("plane");
    let src_t = tenant(2);
    let dst_t = tenant(3);
    let src_zone = plane
      .create_zone(src_t, "alias.example", false, 1)
      .await
      .expect("src zone");
    let dst_zone = plane
      .create_zone(dst_t, "target.example", false, 2)
      .await
      .expect("dst zone");
    let cname_wire = encode_name_wire("dest.target.example").expect("cname");
    plane
      .put_record(&RecordReq {
        tenant_id: src_t,
        zone_id: src_zone.zone_id,
        owner_name: "www.alias.example",
        rtype: 5,
        ttl: 300,
        rdata_wire: &cname_wire,
        now_ms: 3,
      })
      .await
      .expect("put cname");
    plane
      .put_record(&RecordReq {
        tenant_id: dst_t,
        zone_id: dst_zone.zone_id,
        owner_name: "dest.target.example",
        rtype: 1,
        ttl: 300,
        rdata_wire: &[198, 51, 100, 10],
        now_ms: 4,
      })
      .await
      .expect("put target 1");

    let service = AuthorityService::new(plane, NoDynamic, DnsServerConfig::default());
    let first = service
      .lookup(&query("www.alias.example", QType::A))
      .await
      .expect("first alias");
    assert_eq!(first.answer_li.len(), 2);
    assert_eq!(first.answer_li[1].rdata, RData::A([198, 51, 100, 10]));

    // Add an updated A record on target and invalidate only the target owner.
    service
      .dns_plane()
      .put_record(&RecordReq {
        tenant_id: dst_t,
        zone_id: dst_zone.zone_id,
        owner_name: "dest.target.example",
        rtype: 1,
        ttl: 300,
        rdata_wire: &[198, 51, 100, 99],
        now_ms: 5,
      })
      .await
      .expect("put target 2");
    service.invalidate_owner(dst_zone.zone_id, "dest.target.example");

    let refreshed = service
      .lookup(&query("www.alias.example", QType::A))
      .await
      .expect("refreshed alias");
    assert_eq!(refreshed.answer_li.len(), 3);
    assert!(
      refreshed
        .answer_li
        .iter()
        .any(|rr| rr.rdata == RData::A([198, 51, 100, 99]))
    );
  }));
}

#[test]
fn rl10_01_generation_tables_bounded_and_incremental() {
  block_on(Box::pin(async {
    let plane = DnsPlane::new(MemKvStore::new()).expect("plane");
    let t = tenant(4);
    let zone = plane
      .create_zone(t, "gen.example", false, 1)
      .await
      .expect("zone");
    plane
      .put_record(&RecordReq {
        tenant_id: t,
        zone_id: zone.zone_id,
        owner_name: "a.gen.example",
        rtype: 1,
        ttl: 300,
        rdata_wire: &[198, 51, 100, 1],
        now_ms: 2,
      })
      .await
      .expect("put 1");

    let service = AuthorityService::new(plane, NoDynamic, DnsServerConfig::default());
    let first = service
      .lookup(&query("a.gen.example", QType::A))
      .await
      .expect("first");
    assert_eq!(first.answer_li.len(), 1);
    let hits_before = service.cache_stats().hit_cnt;

    for i in 0..10_000_u32 {
      service.invalidate_owner(zone.zone_id, &format!("o{i}.gen.example"));
    }
    assert!(service.cache_stats().gen_entries <= 4096);

    service
      .dns_plane()
      .put_record(&RecordReq {
        tenant_id: t,
        zone_id: zone.zone_id,
        owner_name: "a.gen.example",
        rtype: 1,
        ttl: 300,
        rdata_wire: &[198, 51, 100, 2],
        now_ms: 3,
      })
      .await
      .expect("put 2");
    // Unrelated cached owner survives incremental generation eviction without full-cache wipe.
    let kept = service
      .lookup(&query("a.gen.example", QType::A))
      .await
      .expect("kept cached");
    assert_eq!(kept.answer_li.len(), 1);
    assert_eq!(service.cache_stats().hit_cnt, hits_before + 1);

    // Explicitly invalidating the owner refreshes its cached entry.
    service.invalidate_owner(zone.zone_id, "a.gen.example");
    let refreshed = service
      .lookup(&query("a.gen.example", QType::A))
      .await
      .expect("refreshed");
    assert_eq!(refreshed.answer_li.len(), 2);

    service.clear_cache();
    assert_eq!(service.cache_stats().gen_entries, 0);
  }));
}
