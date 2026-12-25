//! O10 acceptance tests: lockless `PackAccumulator` aggregation, bounded `PackIndexCache`
//! single-range needle reads, `PackView::iter` corruption rejection, and `CompactionPicker` reclaim.

use std::{cell::RefCell, rc::Rc};

use anydb_mock_obj::MemObjStore;
use anydb_obj_ec::EcProfile;
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, MAX_PACKED_ITEM_BYTES, MIN_PACKED_ITEM_BYTES,
  PackAccumulator, PackIndexCache, PoolCfg, PoolCluster, PoolErr,
};
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use blob_pack::{CompactionPolicy, PackStat};

type RangeLog = Rc<RefCell<Vec<(String, RangeSpec)>>>;

#[derive(Clone)]
struct CountingDrive {
  inner: MemObjStore,
  range_calls: RangeLog,
  get_calls: Rc<RefCell<Vec<String>>>,
}

impl CountingDrive {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      range_calls: Rc::new(RefCell::new(Vec::new())),
      get_calls: Rc::new(RefCell::new(Vec::new())),
    }
  }

  fn clear(&self) {
    self.range_calls.borrow_mut().clear();
    self.get_calls.borrow_mut().clear();
  }
}

impl ObjStore for CountingDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.get_calls.borrow_mut().push(key.as_str().to_owned());
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self
      .range_calls
      .borrow_mut()
      .push((key.as_str().to_owned(), range));
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn make_cluster() -> (PoolCluster<CountingDrive, MemObjStore>, Vec<CountingDrive>) {
  let profile = EcProfile::new(4, 2, 1024).unwrap();
  let drives: Vec<CountingDrive> = (0..6).map(|_| CountingDrive::new()).collect();
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, d)| DriveSpec::new(format!("o10-d{i}"), d.clone()))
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
  cluster.commit_expand(ticket).unwrap();
  (cluster, drives)
}

#[hio::test]
async fn o10_pack_accumulator_cached_range_read_verify_and_compact() {
  let (cluster, drives) = make_cluster();
  let mut acc = PackAccumulator::new(100, MAX_PACKED_ITEM_BYTES);
  assert!(acc.is_empty());

  let item_a = vec![0x1a; MIN_PACKED_ITEM_BYTES];
  let item_b = vec![0x2b; 32 * 1024];
  let item_c = vec![0x3c; 24 * 1024];
  assert!(!acc.push(1, &item_a).unwrap());
  assert!(!acc.push(2, &item_b).unwrap());
  assert!(!acc.push(3, &item_c).unwrap());
  assert_eq!(acc.len(), 3);

  let old_pack = ObjKey::parse("pack/vol_0100").unwrap();
  let meta = acc
    .seal_into_pool(&cluster, &old_pack, 101, PutCond::if_absent())
    .await
    .unwrap()
    .unwrap();
  assert!(acc.is_empty());
  assert_eq!(acc.pack_id(), 101);
  assert!(meta.size_byte > (item_a.len() + item_b.len() + item_c.len()) as u64);

  // Verify full pack integrity via PackView::iter.
  let spans = cluster.verify_packed_volume(&old_pack).await.unwrap();
  assert_eq!(spans.len(), 3);

  // Bounded index cache warms on first needle read and serves subsequent needles
  // with zero whole-volume reads and only 1 needle range read.
  let mut cache = PackIndexCache::new(16 * 1024);
  let got_b = cluster
    .get_ec_packed_needle_cached(&mut cache, &old_pack, 2)
    .await
    .unwrap();
  assert_eq!(got_b, item_b);
  assert_eq!(cache.len(), 1);
  assert!(cache.used_bytes() <= 16 * 1024);

  for d in &drives {
    d.clear();
  }
  let got_c = cluster
    .get_ec_packed_needle_cached(&mut cache, &old_pack, 3)
    .await
    .unwrap();
  assert_eq!(got_c, item_c);
  assert!(
    drives.iter().all(|d| d.get_calls.borrow().is_empty()),
    "cached needle read must not trigger whole-pack get()"
  );
  // Cached needle read fetches only the needle byte span, never re-reading trailer or index.
  let cached_bytes: u64 = drives
    .iter()
    .flat_map(|d| {
      d.range_calls
        .borrow()
        .iter()
        .map(|(_, r)| u64::from(r.len))
        .collect::<Vec<_>>()
    })
    .sum();
  assert!(
    cached_bytes <= item_c.len() as u64 + 64,
    "cached needle read must only fetch needle record bytes, fetched {cached_bytes}"
  );

  // CompactionPicker ranks low-survival packs and migrates only live needles to new pack.
  let candidates = cluster.plan_pack_compaction(
    &[
      PackStat {
        pack_id: 100,
        total_bytes: 100_000_000,
        live_bytes: 20_000_000,
      },
      PackStat {
        pack_id: 101,
        total_bytes: 100_000_000,
        live_bytes: 95_000_000,
      },
    ],
    CompactionPolicy::default(),
  );
  assert_eq!(candidates, vec![100]);

  let new_pack = ObjKey::parse("pack/vol_0101").unwrap();
  let new_meta = cluster
    .compact_packed_volume(&old_pack, &new_pack, 101, &[1, 3], PutCond::if_absent())
    .await
    .unwrap()
    .unwrap();
  assert!(new_meta.size_byte < meta.size_byte);
  cache.invalidate(old_pack.as_str());

  // Old pack removed; live needles intact in new pack; dead needle 2 absent.
  assert!(matches!(
    cluster.head(&old_pack).await,
    Err(ObjErr::NotFound)
  ));
  assert_eq!(
    cluster
      .get_ec_packed_needle_cached(&mut cache, &new_pack, 1)
      .await
      .unwrap(),
    item_a
  );
  assert_eq!(
    cluster
      .get_ec_packed_needle_cached(&mut cache, &new_pack, 3)
      .await
      .unwrap(),
    item_c
  );
  assert!(matches!(
    cluster
      .get_ec_packed_needle_cached(&mut cache, &new_pack, 2)
      .await,
    Err(PoolErr::Obj(ObjErr::NotFound))
  ));
}

#[hio::test]
async fn o10_corrupt_pack_rejected_100_percent() {
  let (cluster, drives) = make_cluster();
  let pack_key = ObjKey::parse("pack/corrupt").unwrap();
  let meta = cluster
    .put_ec_packed_batch(
      &pack_key,
      200,
      &[(7, b"needle-seven"), (8, b"needle-eight")],
      PutCond::if_absent(),
    )
    .await
    .unwrap();

  // Corrupt shard 0 on drive 0 and drive 1 (if needed) or corrupt shard 0 at needle offset.
  let shard0 = ObjKey::parse(&format!(
    "p/1/s/0/v/{:016x}/o/{}/d/0",
    meta.version,
    pack_key.as_str()
  ))
  .unwrap();
  let mut s0 = drives[0].inner.get(&shard0).await.unwrap().data;
  s0[0] ^= 0xff;
  drives[0]
    .inner
    .put(&shard0, &s0, PutCond::overwrite())
    .await
    .unwrap();

  assert!(matches!(
    cluster.verify_packed_volume(&pack_key).await,
    Err(PoolErr::Obj(ObjErr::Corrupt { .. }))
  ));
}

#[hio::test]
async fn o10_pack_index_cache_eviction_and_invalidation_stay_accurate() {
  let (cluster, drives) = make_cluster();
  let mut pack_keys = Vec::new();
  for i in 0..8_u64 {
    let key = ObjKey::parse(&format!("pack/cache_{i:02}")).unwrap();
    let p1 = vec![(i as u8).wrapping_add(1); MIN_PACKED_ITEM_BYTES];
    let p2 = vec![(i as u8).wrapping_add(17); MIN_PACKED_ITEM_BYTES];
    cluster
      .put_ec_packed_batch(&key, 300 + i, &[(1, &p1), (2, &p2)], PutCond::if_absent())
      .await
      .unwrap();
    pack_keys.push((key, p1, p2));
  }

  // Budget accommodates only ~3 pack indexes (~160B each) so older ones evict cleanly.
  let mut cache = PackIndexCache::new(512);
  for (key, p1, _) in &pack_keys {
    assert_eq!(
      cluster
        .get_ec_packed_needle_cached(&mut cache, key, 1)
        .await
        .unwrap(),
      *p1
    );
  }
  assert!(cache.used_bytes() <= 512);
  assert!(cache.len() < pack_keys.len());

  // Most recent pack stays cached (no trailer/index re-fetch); invalidate evicts it cleanly.
  let last = pack_keys.last().unwrap();
  for d in &drives {
    d.clear();
  }
  assert_eq!(
    cluster
      .get_ec_packed_needle_cached(&mut cache, &last.0, 2)
      .await
      .unwrap(),
    last.2
  );
  assert!(drives.iter().all(|d| d.get_calls.borrow().is_empty()));
  assert!(cache.invalidate(last.0.as_str()));
  assert!(!cache.invalidate(last.0.as_str()));
}
