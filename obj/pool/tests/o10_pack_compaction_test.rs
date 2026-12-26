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

fn push_compact_u64(out: &mut String, mut v: u64) {
  const SMALL: &[u8; 37] = b"-0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";
  const B64: &[u8; 64] = b"-0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ_abcdefghijklmnopqrstuvwxyz";
  if v < SMALL.len() as u64 {
    out.push(char::from(SMALL[v as usize]));
    return;
  }
  let mut buf = [0_u8; 11];
  let mut len = 0_usize;
  while v > 0 {
    buf[len] = B64[(v & 63) as usize];
    v >>= 6;
    len += 1;
  }
  out.push(char::from(b'a' + (len as u8 - 1)));
  for &b in buf[..len].iter().rev() {
    out.push(char::from(b));
  }
}

fn compact_shard_key(
  pool_id: u32,
  set_id: u32,
  version: u64,
  key: &ObjKey,
  shard: usize,
) -> ObjKey {
  let mut raw = String::with_capacity(24 + key.as_str().len());
  raw.push('p');
  push_compact_u64(&mut raw, u64::from(pool_id));
  push_compact_u64(&mut raw, u64::from(set_id));
  push_compact_u64(&mut raw, version);
  raw.push('o');
  raw.push('/');
  raw.push_str(key.as_str());
  raw.push('/');
  push_compact_u64(&mut raw, shard as u64);
  ObjKey::parse(&raw).unwrap()
}

type RangeLog = Rc<RefCell<Vec<(String, RangeSpec)>>>;

#[derive(Clone)]
struct CountingDrive {
  inner: MemObjStore,
  range_calls: RangeLog,
  get_calls: Rc<RefCell<Vec<String>>>,
  head_calls: Rc<RefCell<Vec<String>>>,
}

impl CountingDrive {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      range_calls: Rc::new(RefCell::new(Vec::new())),
      get_calls: Rc::new(RefCell::new(Vec::new())),
      head_calls: Rc::new(RefCell::new(Vec::new())),
    }
  }

  fn clear(&self) {
    self.range_calls.borrow_mut().clear();
    self.get_calls.borrow_mut().clear();
    self.head_calls.borrow_mut().clear();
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
    self.head_calls.borrow_mut().push(key.as_str().to_owned());
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    self.inner.delete_if_version(key, expected_version).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn make_cluster_with(
  data_shards: u8,
  parity_shards: u8,
) -> (PoolCluster<CountingDrive, MemObjStore>, Vec<CountingDrive>) {
  let profile = EcProfile::new(data_shards, parity_shards, u32::from(data_shards) * 256).unwrap();
  let drives: Vec<CountingDrive> = (0..usize::from(data_shards + parity_shards))
    .map(|_| CountingDrive::new())
    .collect();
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

fn make_cluster() -> (PoolCluster<CountingDrive, MemObjStore>, Vec<CountingDrive>) {
  make_cluster_with(4, 2)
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
  let shard0 = compact_shard_key(1, 0, meta.version, &pack_key, 0);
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

#[hio::test]
async fn os1_03_compact_guards_same_key_skips_full_get_and_head_and_streams_1000_needles() {
  // 1. Streaming PackAccumulator pushes 1000 x 32 KiB needles cleanly without per-needle Vec<u8>
  //    (use 10+2 EC so each 3.2 MiB shard stays below MemObjStore's 4 MiB single-put ceiling).
  let (wide_cluster, _wide_drives) = make_cluster_with(10, 2);
  let mut acc = PackAccumulator::new(400, 64 * 1024 * 1024);
  for id in 1..=1000_u64 {
    let payload = vec![(id & 0xff) as u8; 32 * 1024];
    let full = acc.push(id, &payload).unwrap();
    assert!(!full);
  }
  assert_eq!(acc.len(), 1000);
  let big_key = ObjKey::parse("pack/vol_0400").unwrap();
  let big_meta = acc
    .seal_into_pool(&wide_cluster, &big_key, 401, PutCond::if_absent())
    .await
    .unwrap()
    .unwrap();
  assert!(acc.is_empty());
  assert_eq!(acc.pack_id(), 401);
  assert!(big_meta.size_byte >= 1000 * 32 * 1024);
  assert_eq!(
    wide_cluster
      .get_ec_packed_needle(&big_key, 777)
      .await
      .unwrap(),
    vec![(777 & 0xff) as u8; 32 * 1024]
  );

  // 2. Build a 10-needle pack (10% live survival test + same-key guard + missing live id).
  let (cluster, drives) = make_cluster();
  let old_pack = ObjKey::parse("pack/os1_old").unwrap();
  let mut items = Vec::new();
  for id in 1..=10_u64 {
    items.push((id, vec![(id as u8).wrapping_mul(11); 20 * 1024]));
  }
  let refs: Vec<(u64, &[u8])> = items.iter().map(|(id, v)| (*id, v.as_slice())).collect();
  let old_meta = cluster
    .put_ec_packed_batch(&old_pack, 500, &refs, PutCond::if_absent())
    .await
    .unwrap();

  // In-place compaction (old_pack == new_pack) must be rejected immediately without data loss.
  assert!(matches!(
    cluster
      .compact_packed_volume(&old_pack, &old_pack, 500, &[1], PutCond::overwrite())
      .await,
    Err(PoolErr::Obj(ObjErr::InvalidArg(_)))
  ));
  assert_eq!(
    cluster.head(&old_pack).await.unwrap().size_byte,
    old_meta.size_byte
  );
  assert_eq!(
    cluster.get_ec_packed_needle(&old_pack, 2).await.unwrap(),
    items[1].1
  );

  // Missing live blob id returns NotFound and leaves old_pack intact.
  let absent_new = ObjKey::parse("pack/os1_absent").unwrap();
  assert!(matches!(
    cluster
      .compact_packed_volume(&old_pack, &absent_new, 501, &[9999], PutCond::if_absent())
      .await,
    Err(PoolErr::Obj(ObjErr::NotFound))
  ));
  assert_eq!(
    cluster.head(&old_pack).await.unwrap().size_byte,
    old_meta.size_byte
  );

  // 10% live survival compaction: zero full-pack get() and zero redundant head_ec(new_pack).
  for d in &drives {
    d.clear();
  }
  let new_pack = ObjKey::parse("pack/os1_new").unwrap();
  let new_meta = cluster
    .compact_packed_volume(&old_pack, &new_pack, 502, &[1], PutCond::if_absent())
    .await
    .unwrap()
    .unwrap();
  assert!(new_meta.size_byte < 30 * 1024);
  assert!(
    drives.iter().all(|d| d.get_calls.borrow().is_empty()),
    "compaction must not read whole old_pack via get()"
  );
  let new_heads: usize = drives
    .iter()
    .map(|d| {
      d.head_calls
        .borrow()
        .iter()
        .filter(|k| k.contains(new_pack.as_str()))
        .count()
    })
    .sum();
  assert_eq!(
    new_heads, 0,
    "compaction must not issue redundant head_ec on new_pack"
  );
  assert!(matches!(
    cluster.head(&old_pack).await,
    Err(ObjErr::NotFound)
  ));
  assert_eq!(
    cluster.get_ec_packed_needle(&new_pack, 1).await.unwrap(),
    items[0].1
  );
  for dead_id in 2..=10_u64 {
    assert!(matches!(
      cluster.get_ec_packed_needle(&new_pack, dead_id).await,
      Err(PoolErr::Obj(ObjErr::NotFound))
    ));
  }
}
