//! SF04 regression tests: multi-chunk Raw objects route through `ec::map_range` exact
//! sub-shard reads without full-chunk reconstruction, and `put_ec_packed_batch` seals
//! as a single contiguous `Raw` chunk (`K + M` shards total).

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_ec::EcProfile;
use anydb_obj_pool::{
  ClusterCfg, DEFAULT_HOT_CHUNK_BYTE, DriveSpec, ErasureSetCfg, PackIndexCache, PoolCfg,
  PoolCluster,
};
use anydb_spi_obj::{
  CodecKind, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond,
  RangeSpec,
};
use anydb_spi_type::{Epoch, PoolId, SetId};

type RangeLog = Rc<RefCell<Vec<(String, RangeSpec)>>>;

#[derive(Clone)]
struct TrackDrive {
  inner: MemObjStore,
  get_calls: Rc<RefCell<Vec<String>>>,
  range_calls: RangeLog,
  fail_reads: Rc<Cell<bool>>,
}

impl TrackDrive {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      get_calls: Rc::new(RefCell::new(Vec::new())),
      range_calls: Rc::new(RefCell::new(Vec::new())),
      fail_reads: Rc::new(Cell::new(false)),
    }
  }

  fn clear(&self) {
    self.get_calls.borrow_mut().clear();
    self.range_calls.borrow_mut().clear();
  }
}

impl ObjStore for TrackDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.get_calls.borrow_mut().push(key.as_str().to_owned());
    if self.fail_reads.get() {
      return Err(ObjErr::Backend("injected drive get fault".into()));
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self
      .range_calls
      .borrow_mut()
      .push((key.as_str().to_owned(), range));
    if self.fail_reads.get() {
      return Err(ObjErr::Backend("injected drive range fault".into()));
    }
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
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

fn make_cluster(stripe_byte: u32) -> (PoolCluster<TrackDrive, MemObjStore>, Vec<TrackDrive>) {
  let profile = EcProfile::new(4, 2, stripe_byte).unwrap();
  let drives: Vec<TrackDrive> = (0..6).map(|_| TrackDrive::new()).collect();
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, d)| DriveSpec::new(format!("sf04-d{i}"), d.clone()))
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
async fn sf04_multichunk_raw_range_read_uses_subshard_map_range() {
  let (cluster, drives) = make_cluster(4096);
  let total = DEFAULT_HOT_CHUNK_BYTE * 2 + 128 * 1024;
  let payload: Vec<u8> = (0..total).map(|i| ((i * 29 + 11) & 0xff) as u8).collect();
  let key = ObjKey::parse("sf04/raw-multi").unwrap();

  cluster
    .put_ec(
      &key,
      &payload,
      PutCond::if_absent().with_codec(CodecKind::Raw),
    )
    .await
    .unwrap();

  // Single-chunk subrange read inside chunk 1.
  for d in &drives {
    d.clear();
  }
  let off1 = DEFAULT_HOT_CHUNK_BYTE as u64 + 1024;
  let len1 = 2048_u32;
  let got1 = cluster
    .range_read_ec(
      &key,
      RangeSpec {
        off: off1,
        len: len1,
      },
    )
    .await
    .unwrap();
  assert_eq!(got1, payload[off1 as usize..off1 as usize + len1 as usize]);

  let total_gets: usize = drives.iter().map(|d| d.get_calls.borrow().len()).sum();
  assert_eq!(
    total_gets, 0,
    "Raw multi-chunk range_read must use sub-shard range_read, not full-chunk get"
  );
  let ranges: Vec<(String, RangeSpec)> = drives
    .iter()
    .flat_map(|d| d.range_calls.borrow().clone())
    .collect();
  assert!(!ranges.is_empty());
  let chunk1_marker = format!("c0/{}/", key.as_str());
  for (shard_key, r) in &ranges {
    assert!(
      shard_key.contains(&chunk1_marker),
      "expected only chunk 1 shard, got {shard_key}"
    );
    assert!(r.len <= len1, "sub-shard read amplified: {r:?}");
  }

  // Cross-chunk range read straddling chunk 0 -> chunk 1 boundary.
  for d in &drives {
    d.clear();
  }
  let off2 = DEFAULT_HOT_CHUNK_BYTE as u64 - 512;
  let len2 = 1536_u32;
  let got2 = cluster
    .range_read_ec(
      &key,
      RangeSpec {
        off: off2,
        len: len2,
      },
    )
    .await
    .unwrap();
  assert_eq!(got2, payload[off2 as usize..off2 as usize + len2 as usize]);
  let total_gets2: usize = drives.iter().map(|d| d.get_calls.borrow().len()).sum();
  assert_eq!(
    total_gets2, 0,
    "cross-chunk Raw range_read must not call full-chunk get"
  );

  // Degraded sub-shard range read with 1 offline data drive still recovers via stripe parity.
  drives[0].fail_reads.set(true);
  for d in &drives {
    d.clear();
  }
  let got3 = cluster
    .range_read_ec(
      &key,
      RangeSpec {
        off: off1,
        len: len1,
      },
    )
    .await
    .unwrap();
  assert_eq!(got3, payload[off1 as usize..off1 as usize + len1 as usize]);
  let total_gets3: usize = drives.iter().map(|d| d.get_calls.borrow().len()).sum();
  assert_eq!(
    total_gets3, 0,
    "degraded Raw sub-shard recovery must use stripe-level range_read"
  );
}

#[hio::test]
async fn sf04_put_ec_packed_batch_writes_single_contiguous_raw_chunk() {
  let (cluster, drives) = make_cluster(4096);
  // 20 * 128 KiB = 2.5 MiB packed volume (> DEFAULT_HOT_CHUNK_BYTE and > DEFAULT_COLD_CHUNK_BYTE).
  let item_len = 128 * 1024;
  let payloads: Vec<Vec<u8>> = (0..20_u64)
    .map(|i| vec![(i as u8).wrapping_mul(17).wrapping_add(3); item_len])
    .collect();
  let refs: Vec<(u64, &[u8])> = payloads
    .iter()
    .enumerate()
    .map(|(i, p)| (1000 + i as u64, p.as_slice()))
    .collect();

  let pack_key = ObjKey::parse("sf04/pack-single-chunk").unwrap();
  cluster
    .put_ec_packed_batch(&pack_key, 42, &refs, PutCond::if_absent())
    .await
    .unwrap();

  let mut shard_obj_cnt = 0_usize;
  let chunk0_marker = format!("o/{}/", pack_key.as_str());
  for d in &drives {
    let page = d.list_page(&ListPageReq::prefix("", 1024)).await.unwrap();
    for item in page.item_li {
      assert!(
        item.key.as_str().contains(&chunk0_marker),
        "packed batch must seal as 1 contiguous Raw chunk, found multi-chunk shard {}",
        item.key.as_str()
      );
      shard_obj_cnt += 1;
    }
  }
  assert_eq!(
    shard_obj_cnt, 6,
    "4+2 pack volume must write exactly 6 shards total"
  );

  for d in &drives {
    d.clear();
  }
  let mut cache = PackIndexCache::new(4 * 1024 * 1024);
  let needle_17 = cluster
    .get_ec_packed_needle_cached(&mut cache, &pack_key, 1017)
    .await
    .unwrap();
  assert_eq!(needle_17, payloads[17]);
  let total_gets: usize = drives.iter().map(|d| d.get_calls.borrow().len()).sum();
  assert_eq!(
    total_gets, 0,
    "packed needle read must use sub-shard range_read, not get"
  );
}
