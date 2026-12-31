//! SF04 regression tests: multi-chunk Raw objects route through `ec::map_range` exact
//! sub-shard reads without full-chunk reconstruction, and `put_ec_packed_batch` seals
//! as a single contiguous `Raw` chunk (`K + M` shards total).

use std::{
  cell::{Cell, RefCell},
  env::temp_dir,
  fs,
  future::pending,
  io::{Read as _, Seek as _, SeekFrom},
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_obj_pool::{
  ClusterCfg, DEFAULT_HOT_CHUNK_BYTE, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, PoolErr,
  single_drive_profile,
};
use anydb_spi_obj::{
  CodecKind, DeleteCond, DirectBypassReason, DirectTransferProbe, ListPage, ListPageReq, ObjData,
  ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore, PinnedClone, PutCond, RangeSpec,
  StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use blob_pack::{NEEDLE_HDR_LEN, PackTrailer, TRAILER_LEN};
use ec_stripe::EcProfile;

type RangeLog = Rc<RefCell<Vec<(String, RangeSpec)>>>;

#[derive(Clone)]
struct TrackDrive {
  inner: MemObjStore,
  get_calls: Rc<RefCell<Vec<String>>>,
  range_calls: RangeLog,
  range_bytes: Rc<Cell<usize>>,
  puts: Rc<Cell<usize>>,
  uploads: Rc<Cell<usize>>,
  pause_upload: Rc<Cell<bool>>,
  upload_paused: Rc<Cell<bool>>,
  fail_reads: Rc<Cell<bool>>,
}

impl TrackDrive {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      get_calls: Rc::new(RefCell::new(Vec::new())),
      range_calls: Rc::new(RefCell::new(Vec::new())),
      range_bytes: Rc::default(),
      puts: Rc::default(),
      uploads: Rc::default(),
      pause_upload: Rc::default(),
      upload_paused: Rc::default(),
      fail_reads: Rc::new(Cell::new(false)),
    }
  }

  fn clear(&self) {
    self.get_calls.borrow_mut().clear();
    self.range_calls.borrow_mut().clear();
    self.range_bytes.set(0);
  }
}

impl ObjStreamStore for TrackDrive {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, mut next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.uploads.set(self.uploads.get() + 1);
    let mut received = false;
    self
      .inner
      .put_stream(init, || {
        let chunk = next_chunk();
        let pause = received && self.pause_upload.get();
        received = true;
        async move {
          if pause {
            self.upload_paused.set(true);
            pending::<()>().await;
          }
          chunk.await
        }
      })
      .await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

impl ObjStore for TrackDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.puts.set(self.puts.get() + 1);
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
    let bytes = self.inner.range_read(key, range).await?;
    self.range_bytes.set(self.range_bytes.get() + bytes.len());
    Ok(bytes)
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

async fn make_cluster(stripe_byte: u32) -> (PoolCluster<TrackDrive, MemObjStore>, Vec<TrackDrive>) {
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
  cluster.commit_expand_persisted(ticket).await.unwrap();
  (cluster, drives)
}

#[hio::test]
async fn sf04_multichunk_raw_range_read_uses_subshard_map_range() {
  let (cluster, drives) = make_cluster(4096).await;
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
  let (cluster, drives) = make_cluster(4096).await;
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
    assert_eq!(d.puts.get(), 1, "sub-limit shard must use unary put");
    assert_eq!(d.uploads.get(), 0, "sub-limit shard must not stream");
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

// Check the physical drive requests and returned bytes independently of the logical result.
// The compact shard suffixes "-", "0" and "2" identify data shards zero, one and three.
fn assert_drive_reads(drives: &[TrackDrive], expected: &[(&str, u64, usize)]) {
  let mut actual = Vec::new();
  let mut read_bytes = 0;
  for drive in drives {
    assert!(
      drive.get_calls.borrow().is_empty(),
      "unexpected full shard read"
    );
    for (key, range) in drive.range_calls.borrow().iter() {
      let (_, suffix) = key.rsplit_once('/').unwrap();
      actual.push((suffix.to_owned(), range.off, range.len as usize));
    }
    read_bytes += drive.range_bytes.get();
    drive.clear();
  }
  actual.sort_unstable_by(|a, b| (a.1, &a.0).cmp(&(b.1, &b.0)));
  assert_eq!(actual.len(), expected.len(), "{actual:?}");
  for ((shard, off, len), want) in actual.iter().zip(expected) {
    assert_eq!((shard.as_str(), *off, *len), *want);
  }
  assert_eq!(read_bytes, expected.iter().map(|r| r.2).sum::<usize>());
}

#[hio::test]
async fn sf04_exact_64_mib_pack_reads_tail_and_needle_without_amplification() {
  // Run sequentially to retain only one volume and its six shards at a time.
  let want = (64 * 1024 * 1024, 48, 16 * 1024);
  assert_eq!(check_pack_reads(256 * 1024).await, want);
  assert_eq!(check_pack_reads(64 * 1024).await, want);
}

async fn check_pack_reads(stripe: u32) -> (u64, usize, usize) {
  const PACK: usize = 64 * 1024 * 1024;
  const NEEDLE: usize = 16 * 1024;
  const TAIL: usize = 48;
  // The 78-entry v1 index and trailer occupy 640 bytes. Reuse the same filler slice
  // for all large records instead of retaining a second 64 MiB body in the test.
  const META: usize = 640;
  const FRAME: usize = 852 * 1024;
  const FIRST: usize = (NEEDLE + NEEDLE_HDR_LEN).next_multiple_of(64);
  let needle: Vec<u8> = (0..NEEDLE).map(|i| (i % 251) as u8).collect();
  let filler = vec![0xa7; FRAME - NEEDLE_HDR_LEN];
  let mut items = vec![(1, needle.as_slice())];
  items.extend((2..=77).map(|id| (id, filler.as_slice())));
  let last_len = PACK - META - FIRST - 76 * FRAME - NEEDLE_HDR_LEN;
  items.push((78, &filler[..last_len]));
  let (cluster, drives) = make_cluster(stripe).await;
  let key = ObjKey::parse("sf04/pack-64-mib").unwrap();
  let meta = cluster
    .put_ec_packed_batch(&key, 42, &items, PutCond::if_absent())
    .await
    .unwrap();
  assert_eq!(meta.size_byte, PACK as u64);
  assert_eq!(meta.codec, CodecKind::Raw);
  for drive in &drives {
    let page = drive.list_page(&ListPageReq::prefix("", 2)).await.unwrap();
    assert_eq!(page.item_li.len(), 1);
    let stored = drive.head(&page.item_li[0].key).await.unwrap();
    assert_eq!(stored.size_byte, (PACK / 4) as u64);
    assert_eq!(
      drive.puts.get(),
      0,
      "16 MiB shard must stream, not call put"
    );
    assert_eq!(drive.uploads.get(), 1);
    drive.clear();
  }

  let shard_end = (PACK / 4) as u64;
  let tail = cluster
    .range_read_ec(
      &key,
      RangeSpec {
        off: (PACK - TAIL) as u64,
        len: TAIL as u32,
      },
    )
    .await
    .unwrap();
  assert_drive_reads(&drives, &[("2", shard_end - TAIL as u64, TAIL)]);
  // The requested tail window includes the actual v1 trailer plus the end of the index.
  let trailer = PackTrailer::decode(&tail[TAIL - TRAILER_LEN..]).unwrap();
  assert_eq!(trailer.pack_id, 42);
  assert_eq!(trailer.entry_n, 78);
  assert_eq!(trailer.index_offset, (PACK - META) as u64);

  let payload = cluster
    .range_read_ec(
      &key,
      RangeSpec {
        off: NEEDLE_HDR_LEN as u64,
        len: NEEDLE as u32,
      },
    )
    .await
    .unwrap();
  assert_eq!(payload, needle);
  let split = stripe as usize / 4 == NEEDLE;
  let mut record = Vec::new();
  if split {
    // With 64 KiB stripes the header displaces 16 payload bytes into the next shard.
    assert_drive_reads(
      &drives,
      &[
        ("0", 0, NEEDLE_HDR_LEN),
        ("-", NEEDLE_HDR_LEN as u64, NEEDLE - NEEDLE_HDR_LEN),
      ],
    );
    record.extend([("-", 0, NEEDLE), ("0", 0, NEEDLE_HDR_LEN)]);
  } else {
    assert_drive_reads(&drives, &[("-", NEEDLE_HDR_LEN as u64, NEEDLE)]);
    record.push(("-", 0, NEEDLE_HDR_LEN + NEEDLE));
  }

  // A complete cold needle lookup also validates the trailer, index and record header.
  assert_eq!(cluster.get_ec_packed_needle(&key, 1).await.unwrap(), needle);
  record.extend([
    ("2", shard_end - META as u64, META - TRAILER_LEN),
    ("2", shard_end - TRAILER_LEN as u64, TRAILER_LEN),
  ]);
  assert_drive_reads(&drives, &record);
  (meta.size_byte, tail.len(), payload.len())
}

#[hio::test]
async fn sf04_raw_16_mib_object_reads_one_16_kib_data_slice() {
  let (cluster, drives) = make_cluster(64 * 1024).await;
  let key = ObjKey::parse("sf04/raw-16-mib").unwrap();
  let mut data = vec![0x53; 16 * 1024 * 1024];
  let block = 16 * 1024;
  data[..block].fill(0xc9);
  let meta = cluster
    .put_ec(&key, &data, PutCond::if_absent().with_codec(CodecKind::Raw))
    .await
    .unwrap();
  assert_eq!(meta.size_byte, data.len() as u64);
  for drive in &drives {
    drive.clear();
  }
  let payload = cluster
    .range_read_ec(
      &key,
      RangeSpec {
        off: 0,
        len: block as u32,
      },
    )
    .await
    .unwrap();
  assert_eq!(payload, data[..block]);
  assert_drive_reads(&drives, &[("-", 0, block)]);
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
    type PinnedFile = <DiskObjStore as ObjStreamStore>::PinnedFile;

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
    ) -> ObjResult<DirectTransferProbe<Self::PinnedFile>> {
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
      let PinnedClone::Duplicated(mut std_file) = file.clone_pinned() else {
        panic!("expected a pinned file that duplicates to a standard file");
      };
      std_file
        .seek(SeekFrom::Start(file_offset))
        .expect("seek segment");
      let mut probed = vec![0_u8; len as usize];
      std_file
        .read_exact(&mut probed)
        .expect("read pinned segment");
      assert_eq!(probed, raw_payload);
    }
    other => panic!("expected Direct probe for 1+0 Raw pool, got {other:?}"),
  }
  drop(direct_cluster);
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn sf04_interrupted_large_pack_migration_keeps_source_and_allows_retry() {
  use core::{future::poll_fn, task::Poll};

  let drive = TrackDrive::new();
  let cluster = PoolCluster::open(
    MemObjStore::new(),
    ClusterCfg::default(),
    vec![PoolCfg::new(
      PoolId(3),
      single_drive_profile(64 * 1024),
      1,
      vec![ErasureSetCfg {
        set_id: SetId(0),
        drive_li: vec![DriveSpec::new("pack-stream", drive.clone())],
      }],
    )],
  )
  .await
  .unwrap();
  let src = ObjKey::parse("sf04/source").unwrap();
  let dst = ObjKey::parse("sf04/destination").unwrap();
  let payload = vec![0x34; 1024 * 1024];
  let ids = [1, 2, 3, 4, 5];
  let items: Vec<(u64, &[u8])> = ids.iter().map(|&id| (id, payload.as_slice())).collect();
  let src_meta = cluster
    .put_ec_packed_batch(&src, 1, &items, PutCond::if_absent())
    .await
    .unwrap();
  assert_eq!(drive.uploads.get(), 1);
  assert_eq!(drive.puts.get(), 0, "5 MiB pack shard must stream");

  // Cancel only after the destination has accepted a chunk, independent of encoding speed.
  drive.pause_upload.set(true);
  let mut task = Box::pin(cluster.compact_packed_volume(&src, &dst, 2, &ids, PutCond::if_absent()));
  poll_fn(|cx| {
    assert!(task.as_mut().poll(cx).is_pending());
    if drive.upload_paused.get() {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  })
  .await;
  assert!(
    hio_exec::timeout(Duration::from_millis(5), task)
      .await
      .is_err()
  );
  assert_eq!(drive.uploads.get(), 2);
  assert_eq!(cluster.head(&src).await.unwrap().version, src_meta.version);
  assert_eq!(
    cluster.get_ec_packed_needle(&src, 5).await.unwrap(),
    payload
  );
  assert!(matches!(cluster.head(&dst).await, Err(ObjErr::NotFound)));
  assert_eq!(
    drive
      .list_page(&ListPageReq::prefix("", 4))
      .await
      .unwrap()
      .item_li
      .len(),
    1
  );

  drive.pause_upload.set(false);
  cluster
    .compact_packed_volume(&src, &dst, 2, &ids, PutCond::if_absent())
    .await
    .unwrap()
    .unwrap();
  assert_eq!(drive.uploads.get(), 3);
  assert_eq!(
    cluster.get_ec_packed_needle(&dst, 5).await.unwrap(),
    payload
  );
  assert!(matches!(
    cluster.get_ec_packed_needle(&src, 5).await,
    Err(PoolErr::Obj(ObjErr::NotFound))
  ));
}
