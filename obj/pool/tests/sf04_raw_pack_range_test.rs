//! SF04 regression tests: multi-chunk Raw objects route through `ec::map_range` exact
//! sub-shard reads without full-chunk reconstruction, and `put_ec_packed_batch` seals
//! as a single contiguous `Raw` chunk (`K + M` shards total).

use std::{
  cell::{Cell, RefCell},
  env::temp_dir,
  fs, process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_obj_ec::EcProfile;
use anydb_obj_pool::{
  ClusterCfg, DEFAULT_HOT_CHUNK_BYTE, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster,
  single_drive_profile,
};
use anydb_spi_obj::{
  CodecKind, DeleteCond, DirectBypassReason, DirectTransferProbe, ListPage, ListPageReq, ObjData,
  ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq,
  StreamPutInit,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use hio::fs::File;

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
  let needle_17 = cluster.get_ec_packed_needle(&pack_key, 1017).await.unwrap();
  assert_eq!(needle_17, payloads[17]);
  let total_gets: usize = drives.iter().map(|d| d.get_calls.borrow().len()).sum();
  assert_eq!(
    total_gets, 0,
    "packed needle read must use sub-shard range_read, not get"
  );
}

#[derive(Clone, Default)]
struct TrackMetaReads {
  inner: MemObjStore,
  obj_meta_gets: Rc<Cell<usize>>,
}

impl ObjStore for TrackMetaReads {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if key.as_str().starts_with("sys/pool/obj/") {
      self.obj_meta_gets.set(self.obj_meta_gets.get() + 1);
    }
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

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[hio::test]
async fn sf04_read_session_single_meta_get_and_os5_02_direct_probe_passthrough() {
  let meta = TrackMetaReads::default();
  let profile = EcProfile::new(4, 2, 4096).unwrap();
  let drives: Vec<TrackDrive> = (0..6).map(|_| TrackDrive::new()).collect();
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, d)| DriveSpec::new(format!("sess-d{i}"), d.clone()))
    .collect();
  let pool_cfg = PoolCfg::new(
    PoolId(1),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  );
  let cluster = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![pool_cfg])
    .await
    .unwrap();
  let key = ObjKey::parse("sf04/session-obj").unwrap();
  let data: Vec<u8> = (0..96 * 1024).map(|i| (i & 0xff) as u8).collect();
  cluster
    .put_ec(&key, &data, PutCond::if_absent().with_codec(CodecKind::Raw))
    .await
    .unwrap();

  meta.obj_meta_gets.set(0);
  let session = cluster.open_read_session(&key).await.unwrap();
  assert_eq!(meta.obj_meta_gets.get(), 1);
  let s1 = cluster
    .range_read_with_session(&session, RangeSpec { off: 0, len: 512 })
    .await
    .unwrap();
  let s2 = cluster
    .range_read_with_session(
      &session,
      RangeSpec {
        off: 40_000,
        len: 1024,
      },
    )
    .await
    .unwrap();
  assert_eq!(s1, &data[..512]);
  assert_eq!(s2, &data[40_000..41_024]);
  assert_eq!(
    meta.obj_meta_gets.get(),
    1,
    "reusing ObjReadSession must keep meta.get at 1 across multiple range reads"
  );
  assert!(matches!(
    cluster.probe_direct_transfer(&key, None).await.unwrap(),
    DirectTransferProbe::StreamTransform {
      reason: DirectBypassReason::NotSingleRawDrive,
      ..
    }
  ));

  #[derive(Clone)]
  struct LocalDiskSlot(Rc<DiskObjStore>);

  impl ObjStore for LocalDiskSlot {
    async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
      self.0.put(key, data, cond).await
    }

    async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
      self.0.get(key).await
    }

    async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
      self.0.range_read(key, range).await
    }

    async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
      self.0.head(key).await
    }

    async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
      self.0.delete(key, cond).await
    }

    async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
      self.0.list_page(req).await
    }

    async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
      self.0.fence_epoch(scope, epoch).await
    }
  }

  impl ObjStreamStore for LocalDiskSlot {
    async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
    where
      F: FnMut() -> Fut,
      Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
    {
      self.0.put_stream(init, next_chunk).await
    }

    async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
    where
      F: FnMut(Vec<u8>) -> Fut,
      Fut: Future<Output = ObjResult<()>>,
    {
      self.0.get_stream(req, on_chunk).await
    }

    async fn probe_direct_transfer(
      &self,
      key: &ObjKey,
      range: Option<RangeSpec>,
    ) -> ObjResult<DirectTransferProbe> {
      self.0.probe_direct_transfer(key, range).await
    }
  }

  // Verify 1+0 Raw pool passes direct probe through to DiskObjStore's pinned Rc<File>.
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = temp_dir().join(format!("anydb-os5-02-pool-{}-{nanos}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let disk = DiskObjStore::open(DiskCfg::new(dir.join("disk0")))
    .await
    .unwrap();
  let direct_cluster = PoolCluster::open(
    MemObjStore::new(),
    ClusterCfg::default(),
    vec![PoolCfg::new(
      PoolId(2),
      single_drive_profile(4096),
      1,
      vec![ErasureSetCfg {
        set_id: SetId(0),
        drive_li: vec![DriveSpec::new("direct-d0", LocalDiskSlot(Rc::new(disk)))],
      }],
    )],
  )
  .await
  .unwrap();
  let raw_key = ObjKey::parse("os5_02/raw-1plus0").unwrap();
  let raw_payload = vec![0x5A_u8; 32 * 1024];
  direct_cluster
    .put_ec(
      &raw_key,
      &raw_payload,
      PutCond::if_absent().with_codec(CodecKind::Raw),
    )
    .await
    .unwrap();
  match direct_cluster
    .probe_direct_transfer_drive(&raw_key, None)
    .await
    .unwrap()
  {
    DirectTransferProbe::Direct {
      file,
      file_offset,
      len,
      ..
    } => {
      assert_eq!(len, raw_payload.len() as u64);
      let Some(hio_file) = file.downcast_ref::<File>() else {
        panic!("expected downcast to hio File");
      };
      let (res, buf) = hio_file
        .read_exact_at(vec![0_u8; len as usize], file_offset)
        .await;
      assert!(res.is_ok());
      assert_eq!(buf, raw_payload);
    }
    other => panic!("expected Direct probe for 1+0 Raw pool, got {other:?}"),
  }
  drop(direct_cluster);
  let _ = fs::remove_dir_all(&dir);
}
