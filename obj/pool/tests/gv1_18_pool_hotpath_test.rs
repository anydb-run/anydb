//! GV1_18 regression tests: bounded latest-generation topology loading, streaming pack
//! verification, borrowed-key extent pins, and batched fallback GC catalog reads.

use std::{
  cell::RefCell,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, MAX_PACKED_ITEM_BYTES, PoolCfg, PoolCluster,
};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, PutCond, RangeSpec, ReadPage, ReadPageReq,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use ec_stripe::EcProfile;

fn make_mem_pool(pool_id: u32, prefix: &str, profile: EcProfile) -> PoolCfg<MemObjStore> {
  let drive_li = (0..profile.total_cnt())
    .map(|i| DriveSpec::new(format!("{prefix}-d{i}"), MemObjStore::new()))
    .collect();
  PoolCfg::new(
    PoolId(pool_id),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  )
}

#[derive(Clone)]
struct TopoProbeMeta {
  inner: MemObjStore,
  list_prefixes: Rc<RefCell<Vec<String>>>,
  get_keys: Rc<RefCell<Vec<String>>>,
}

impl TopoProbeMeta {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      list_prefixes: Rc::new(RefCell::new(Vec::new())),
      get_keys: Rc::new(RefCell::new(Vec::new())),
    }
  }

  fn reset(&self) {
    self.list_prefixes.borrow_mut().clear();
    self.get_keys.borrow_mut().clear();
  }

  fn topo_gen_list_cnt(&self) -> usize {
    self
      .list_prefixes
      .borrow()
      .iter()
      .filter(|prefix| prefix.as_str() == "sys/pool/topo/g/")
      .count()
  }

  fn topo_gen_get_keys(&self) -> Vec<String> {
    self
      .get_keys
      .borrow()
      .iter()
      .filter(|key| key.starts_with("sys/pool/topo/g/"))
      .cloned()
      .collect()
  }
}

impl ObjStore for TopoProbeMeta {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.get_keys.borrow_mut().push(key.as_str().to_owned());
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self
      .list_prefixes
      .borrow_mut()
      .push(req.prefix.as_ref().to_owned());
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[hio::test]
async fn gv1_18_topo_load_probes_are_bounded_and_read_only_latest_gen() {
  let profile = EcProfile::new(4, 2, 256).unwrap();
  let meta = TopoProbeMeta::new();
  let cfg = ClusterCfg::default();
  let cluster = PoolCluster::open(meta.clone(), cfg, vec![make_mem_pool(1, "p1", profile)])
    .await
    .unwrap();
  assert_eq!(cluster.generation(), 1);
  let head_key = ObjKey::parse("sys/pool/topo/head").unwrap();
  let head_v1 = meta.inner.get(&head_key).await.unwrap();
  for id in 2..=12_u32 {
    let ticket = cluster
      .preflight_expand(make_mem_pool(id, &format!("p{id}"), profile))
      .unwrap();
    assert_eq!(
      cluster.commit_expand_persisted(ticket).await.unwrap(),
      u64::from(id)
    );
  }

  // Current head: a single bounded probe must confirm the newest generation without
  // reading any historical generation body.
  meta.reset();
  let current = PoolCluster::open(meta.clone(), cfg, vec![make_mem_pool(1, "p1", profile)])
    .await
    .unwrap();
  assert_eq!(current.generation(), 12);
  assert!(
    meta.topo_gen_list_cnt() <= 4,
    "head-current reopen must probe a bounded number of times, saw {}",
    meta.topo_gen_list_cnt()
  );
  assert!(
    meta.topo_gen_get_keys().is_empty(),
    "head-current reopen must not fetch generation bodies: {:?}",
    meta.topo_gen_get_keys()
  );

  // Lagging head: probe count stays bounded regardless of generation history and only the
  // newest generation body is fetched.
  meta
    .inner
    .put(
      &head_key,
      &head_v1.data,
      PutCond::overwrite().with_codec(CodecKind::Raw),
    )
    .await
    .unwrap();
  meta.reset();
  let lagged = PoolCluster::open(meta.clone(), cfg, vec![make_mem_pool(1, "p1", profile)])
    .await
    .unwrap();
  assert_eq!(lagged.generation(), 12);
  let probes = meta.topo_gen_list_cnt();
  assert!(
    (1..=128).contains(&probes),
    "lagging head probes must stay bounded, saw {probes}"
  );
  let gen_keys = meta.topo_gen_get_keys();
  assert_eq!(
    gen_keys,
    vec!["sys/pool/topo/g/000000000000000c".to_owned()],
    "only the newest generation body may be read"
  );

  // Missing head: recover the newest generation with the same bounded probe strategy.
  assert!(
    meta
      .inner
      .delete(&head_key, DeleteCond::any())
      .await
      .unwrap()
  );
  meta.reset();
  let recovered = PoolCluster::open(meta.clone(), cfg, vec![make_mem_pool(1, "p1", profile)])
    .await
    .unwrap();
  assert_eq!(recovered.generation(), 12);
  assert!(
    meta.topo_gen_list_cnt() <= 128,
    "missing-head probes must stay bounded, saw {}",
    meta.topo_gen_list_cnt()
  );
  assert_eq!(
    meta.topo_gen_get_keys(),
    vec!["sys/pool/topo/g/000000000000000c".to_owned()],
    "missing-head recovery must only fetch the newest generation body"
  );
}

#[derive(Clone)]
struct RangeCountDrive {
  inner: MemObjStore,
  get_keys: Rc<RefCell<Vec<String>>>,
  range_li: Rc<RefCell<Vec<RangeSpec>>>,
}

impl RangeCountDrive {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      get_keys: Rc::new(RefCell::new(Vec::new())),
      range_li: Rc::new(RefCell::new(Vec::new())),
    }
  }

  fn reset(&self) {
    self.get_keys.borrow_mut().clear();
    self.range_li.borrow_mut().clear();
  }
}

#[path = "support/pack_stream.rs"]
mod pack_stream;
pack_stream::impl_pack_stream!(RangeCountDrive);

impl ObjStore for RangeCountDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.get_keys.borrow_mut().push(key.as_str().to_owned());
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.range_li.borrow_mut().push(range);
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[hio::test]
async fn gv1_18_verify_packed_volume_streams_bounded_needle_reads() {
  let profile = EcProfile::new(4, 2, 1024).unwrap();
  let drives: Vec<RangeCountDrive> = (0..profile.total_cnt())
    .map(|_| RangeCountDrive::new())
    .collect();
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, drive)| DriveSpec::new(format!("gv-pack-d{i}"), drive.clone()))
    .collect();
  let cfg = PoolCfg::new(
    PoolId(1),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  );
  let cluster = PoolCluster::with_meta_store(MemObjStore::new(), ClusterCfg::default());
  let ticket = cluster.preflight_expand(cfg).unwrap();
  cluster.commit_expand_persisted(ticket).await.unwrap();

  let pack_key = ObjKey::parse("pack/gv1_18_vol").unwrap();
  let needle_len = 20 * 1024;
  let item_li: Vec<(u64, Vec<u8>)> = (1..=4)
    .map(|id| (id, vec![(0x30 + id) as u8; needle_len]))
    .collect();
  let batch: Vec<(u64, &[u8])> = item_li
    .iter()
    .map(|(id, payload)| (*id, payload.as_slice()))
    .collect();
  cluster
    .put_ec_packed_batch(&pack_key, 900, &batch, PutCond::if_absent())
    .await
    .unwrap();

  for drive in &drives {
    drive.reset();
  }
  let spans = cluster.verify_packed_volume(&pack_key).await.unwrap();
  assert_eq!(spans.len(), 4);
  assert!(spans.iter().all(|span| span.raw_len as usize == needle_len));

  assert!(
    drives
      .iter()
      .all(|drive| drive.get_keys.borrow().is_empty()),
    "streaming verification must not fetch whole pack shards"
  );
  let range_li: Vec<RangeSpec> = drives
    .iter()
    .flat_map(|drive| drive.range_li.borrow().clone())
    .collect();
  assert!(
    !range_li.is_empty(),
    "streaming verification must issue bounded range reads"
  );
  let bound = (MAX_PACKED_ITEM_BYTES + 64) as u32;
  assert!(
    range_li.iter().all(|range| range.len <= bound),
    "every verification range read must stay within the bounded small buffer"
  );
}

#[hio::test]
async fn gv1_18_extent_pin_table_tracks_shared_and_distinct_pins() {
  let cluster: PoolCluster<MemObjStore, MemObjStore> =
    PoolCluster::with_meta_store(MemObjStore::new(), ClusterCfg::default());
  let key_a = ObjKey::parse("gv1_18/a").unwrap();
  let key_b = ObjKey::parse("gv1_18/b").unwrap();
  let guard_a1 = cluster.pin_extent(&key_a, PoolId(1), SetId(0), 7);
  let guard_a2 = cluster.pin_extent(&key_a, PoolId(1), SetId(0), 7);
  assert_eq!(cluster.active_extent_pin_cnt(), 1);
  let guard_b = cluster.pin_extent(&key_b, PoolId(1), SetId(0), 7);
  assert_eq!(cluster.active_extent_pin_cnt(), 2);
  let guard_a_v8 = cluster.pin_extent(&key_a, PoolId(1), SetId(0), 8);
  assert_eq!(cluster.active_extent_pin_cnt(), 3);

  drop(guard_a1);
  assert_eq!(cluster.active_extent_pin_cnt(), 3);
  drop(guard_a2);
  assert_eq!(cluster.active_extent_pin_cnt(), 2);
  drop(guard_b);
  assert_eq!(cluster.active_extent_pin_cnt(), 1);
  drop(guard_a_v8);
  assert_eq!(cluster.active_extent_pin_cnt(), 0);
}

#[derive(Clone)]
struct NoReadPageMeta {
  inner: MemObjStore,
}

impl ObjStore for NoReadPageMeta {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn read_page(&self, _req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    Err(ObjErr::Protocol("catalog batch reads unsupported".into()))
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[hio::test]
async fn gv1_18_gc_batches_fallback_reads_without_batch_catalog_support() {
  let profile = EcProfile::new(4, 2, 1024).unwrap();
  let drive_li = (0..profile.total_cnt())
    .map(|i| DriveSpec::new(format!("gcb-d{i}"), MemObjStore::new()))
    .collect();
  let cfg = PoolCfg::new(
    PoolId(1),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  );
  let meta = NoReadPageMeta {
    inner: MemObjStore::new(),
  };
  let cluster = PoolCluster::open(meta, ClusterCfg::default(), vec![cfg])
    .await
    .unwrap();
  for i in 0..4_u32 {
    let key = ObjKey::parse(&format!("gcb/obj_{i}")).unwrap();
    cluster
      .put_ec(&key, &vec![0x40 + i as u8; 4096], PutCond::if_absent())
      .await
      .unwrap();
  }
  for i in 0..4_u32 {
    let key = ObjKey::parse(&format!("gcb/obj_{i}")).unwrap();
    assert!(cluster.delete_ec(&key).await.unwrap());
  }

  // Prime leader-local monotonic grace observation, then advance past default `gc_grace`.
  let t0 = Instant::now();
  let deferred = cluster.run_gc_pass_at(t0, 16).await.unwrap();
  assert_eq!(deferred.deferred_grace, 4, "stats: {deferred:?}");
  let stats = cluster
    .run_gc_pass_at(t0 + Duration::from_secs(60), 16)
    .await
    .unwrap();
  assert_eq!(stats.reclaimed_intents, 4, "stats: {stats:?}");
  assert_eq!(stats.retry_later, 0, "stats: {stats:?}");
}

#[path = "gv1_18_pool_hotpath_test/compact_stream.rs"]
mod compact_stream;
