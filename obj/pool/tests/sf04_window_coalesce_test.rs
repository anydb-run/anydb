//! SF04 window-coalesced Raw range read tests over a real `DiskObjStore` and counting
//! volumes: each intersected data shard frame is read and verified once, driver and
//! volume byte counters stay separated, and corrupt or short reads never leak bytes.

use std::{
  cell::{Cell, RefCell},
  env::temp_dir,
  fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::{MemObjStore, MemVolStore};
use anydb_obj_disk::{
  CatalogEntry, DiskCfg, DiskObjStore, SyncPolicy, seg_proto::SUPERBLOCK_GUARD_SIZE,
};
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, PoolErr, single_drive_profile,
};
use anydb_spi_obj::{
  ChecksumAlg, CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStore, PutCond, RangeSpec, StreamClass, UnsupportedPinned, VolKind, VolResult,
  VolStore,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use ec_stripe::EcProfile;

const STRIPE_BYTE: u32 = 16 * 1024;
const DATA_CNT: usize = 4;
const WINDOW_BYTE: usize = 256 * 1024;
const SHARD_READ_BYTE: usize = WINDOW_BYTE / DATA_CNT;
const BLOCK_BYTE: usize = 128 * 1024;
const VOL_ALIGN: u64 = 4096;
const FRAME_HEADER_LEN: u64 = 32;
const SHORT_PREFIX_BYTE: usize = 8;

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-sf04-win-{tag}-{}-{nanos}", process::id()))
}

fn payload_pattern(size: usize) -> Vec<u8> {
  (0..size)
    .map(|i| ((i.wrapping_mul(131).wrapping_add(17)) & 0xff) as u8)
    .collect()
}

fn raw_cold_cond() -> PutCond {
  PutCond::if_absent()
    .with_stream_class(StreamClass::ColdRepack)
    .with_codec(CodecKind::Raw)
}

fn window_range() -> RangeSpec {
  RangeSpec {
    off: 0,
    len: WINDOW_BYTE as u32,
  }
}

#[derive(Clone)]
struct CountVol {
  inner: MemVolStore,
  read_spans: Rc<RefCell<Vec<(u64, usize)>>>,
}

impl CountVol {
  fn new(inner: MemVolStore) -> Self {
    Self {
      inner,
      read_spans: Rc::new(RefCell::new(Vec::new())),
    }
  }

  fn reset(&self) {
    self.read_spans.borrow_mut().clear();
  }

  /// Flips one bit in the volume page holding `abs_off` without disturbing counters.
  async fn flip_bit(&self, abs_off: u64) {
    let page_start = abs_off / VOL_ALIGN * VOL_ALIGN;
    let mut page = vec![0_u8; VOL_ALIGN as usize];
    let got = self.inner.read_at(page_start, &mut page).await.unwrap();
    assert_eq!(got, page.len());
    page[(abs_off - page_start) as usize] ^= 0x01;
    let wrote = self.inner.write_at(page_start, &page).await.unwrap();
    assert_eq!(wrote, page.len());
    self.inner.flush().await.unwrap();
  }
}

impl VolStore for CountVol {
  type PinnedFile = UnsupportedPinned;

  async fn read_at(&self, offset: u64, buf: &mut [u8]) -> VolResult<usize> {
    let got = self.inner.read_at(offset, buf).await?;
    self.read_spans.borrow_mut().push((offset, got));
    Ok(got)
  }

  async fn write_at(&self, offset: u64, data: &[u8]) -> VolResult<usize> {
    self.inner.write_at(offset, data).await
  }

  async fn flush(&self) -> VolResult<()> {
    self.inner.flush().await
  }

  async fn discard(&self, offset: u64, len: u64) -> VolResult<()> {
    self.inner.discard(offset, len).await
  }

  fn capacity_byte(&self) -> u64 {
    self.inner.capacity_byte()
  }

  async fn refresh_capacity(&self) -> VolResult<u64> {
    self.inner.refresh_capacity().await
  }

  fn align_byte(&self) -> u32 {
    self.inner.align_byte()
  }

  fn vol_kind(&self) -> VolKind {
    self.inner.vol_kind()
  }
}

#[derive(Clone)]
struct DiskDrive {
  store: Rc<DiskObjStore<CountVol>>,
  vol: CountVol,
  range_calls: Rc<RefCell<Vec<(String, RangeSpec)>>>,
  range_bytes: Rc<Cell<usize>>,
  get_calls: Rc<Cell<usize>>,
  short_read: Rc<Cell<bool>>,
}

impl DiskDrive {
  fn new(store: Rc<DiskObjStore<CountVol>>, vol: CountVol) -> Self {
    Self {
      store,
      vol,
      range_calls: Rc::new(RefCell::new(Vec::new())),
      range_bytes: Rc::default(),
      get_calls: Rc::default(),
      short_read: Rc::default(),
    }
  }

  fn reset_reads(&self) {
    self.range_calls.borrow_mut().clear();
    self.range_bytes.set(0);
    self.get_calls.set(0);
    self.vol.reset();
  }

  async fn flip_bit(&self, abs_off: u64) {
    self.vol.flip_bit(abs_off).await;
  }
}

impl ObjStore for DiskDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.store.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.get_calls.set(self.get_calls.get() + 1);
    let mut obj = self.store.get(key).await?;
    if self.short_read.get() {
      let cut = obj.data.len().min(SHORT_PREFIX_BYTE);
      obj.data.truncate(cut);
    }
    Ok(obj)
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    let call = (key.as_str().to_owned(), range);
    self.range_calls.borrow_mut().push(call);
    let bytes = self.store.range_read(key, range).await?;
    let out = if self.short_read.get() {
      let cut = bytes.len().min(SHORT_PREFIX_BYTE);
      bytes[..cut].to_vec()
    } else {
      bytes
    };
    self.range_bytes.set(self.range_bytes.get() + out.len());
    Ok(out)
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.store.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.store.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.store.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.store.fence_epoch(scope, epoch).await
  }
}

#[derive(Clone, Default)]
struct CountMeta {
  inner: MemObjStore,
  obj_gets: Rc<Cell<usize>>,
}

impl ObjStore for CountMeta {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if key.as_str().starts_with("sys/pool/obj/") {
      self.obj_gets.set(self.obj_gets.get() + 1);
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

struct TestCluster {
  cluster: PoolCluster<DiskDrive, CountMeta>,
  drives: Vec<DiskDrive>,
  meta: CountMeta,
  _dirs: Vec<CleanDir>,
}

async fn open_drives(tag: &str, count: usize, seg_bytes: u64) -> (Vec<DiskDrive>, Vec<CleanDir>) {
  let mut drives = Vec::with_capacity(count);
  let mut dirs = Vec::with_capacity(count);
  for idx in 0..count {
    let root = temp_root(&format!("{tag}-d{idx}"));
    let capacity = SUPERBLOCK_GUARD_SIZE as u64 + seg_bytes;
    let mem = MemVolStore::new(capacity, VOL_ALIGN as u32).unwrap();
    let vol = CountVol::new(mem);
    let cfg = DiskCfg {
      root: root.join("disk"),
      block_byte: VOL_ALIGN as u32,
      sync_policy: SyncPolicy::Buffered,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let store = DiskObjStore::open_with_vol_and_seg(cfg, vol.clone(), seg_bytes)
      .await
      .unwrap();
    dirs.push(CleanDir(root));
    drives.push(DiskDrive::new(Rc::new(store), vol));
  }
  (drives, dirs)
}

fn pool_cfg(profile: EcProfile, pool_id: PoolId, drives: &[DiskDrive]) -> PoolCfg<DiskDrive> {
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(idx, drive)| DriveSpec::new(format!("sf04w-d{idx}"), drive.clone()))
    .collect();
  let set = ErasureSetCfg {
    set_id: SetId(0),
    drive_li,
  };
  PoolCfg::new(pool_id, profile, 1, vec![set])
}

impl TestCluster {
  async fn open(
    tag: &str,
    seg_bytes: u64,
    profile: EcProfile,
    pool_id: PoolId,
    drive_cnt: usize,
  ) -> Self {
    let (drives, dirs) = open_drives(tag, drive_cnt, seg_bytes).await;
    let meta = CountMeta::default();
    let cfg = pool_cfg(profile, pool_id, &drives);
    let cluster = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg])
      .await
      .unwrap();
    Self {
      cluster,
      drives,
      meta,
      _dirs: dirs,
    }
  }

  async fn ec(tag: &str, seg_bytes: u64) -> Self {
    let profile = EcProfile::new(DATA_CNT as u8, 2, STRIPE_BYTE).unwrap();
    Self::open(tag, seg_bytes, profile, PoolId(1), DATA_CNT + 2).await
  }

  async fn direct(tag: &str, seg_bytes: u64) -> Self {
    let profile = single_drive_profile(4096);
    Self::open(tag, seg_bytes, profile, PoolId(2), 1).await
  }

  fn reset_all(&self) {
    self.meta.obj_gets.set(0);
    for drive in &self.drives {
      drive.reset_reads();
    }
  }

  fn reset_drive_io(&self) {
    for drive in &self.drives {
      drive.reset_reads();
    }
  }
}

fn aligned_cover(start: u64, len: u64) -> (u64, u64) {
  let s = start / VOL_ALIGN * VOL_ALIGN;
  let e = (start + len).div_ceil(VOL_ALIGN) * VOL_ALIGN;
  (s, e)
}

struct ShardLayout {
  frame_abs: u64,
  payload_abs: u64,
  payload_len: u64,
  key_len: u64,
  stored_len: u64,
  bitrot: bool,
}

impl ShardLayout {
  fn from_entry(entry: &CatalogEntry, seg_bytes: u64) -> Self {
    let frame_abs = SUPERBLOCK_GUARD_SIZE as u64 + (entry.vol_id - 1) * seg_bytes + entry.offset;
    let key_len = u64::from(entry.key_len);
    Self {
      frame_abs,
      payload_abs: frame_abs + FRAME_HEADER_LEN + key_len,
      payload_len: entry.size_byte,
      key_len,
      stored_len: u64::from(entry.stored_len),
      bitrot: u64::from(entry.stored_len) > entry.size_byte,
    }
  }

  /// Exact aligned volume read spans `DiskObjStore` must issue for the first 256 KiB window.
  fn expected_vol_spans(&self) -> Vec<(u64, usize)> {
    if !self.bitrot {
      let total = FRAME_HEADER_LEN + self.key_len + self.stored_len;
      let (start, end) = aligned_cover(self.frame_abs, total);
      return vec![(start, (end - start) as usize)];
    }
    let frame_total = FRAME_HEADER_LEN + self.key_len;
    let (hs, he) = aligned_cover(self.frame_abs, frame_total);
    let block_len = (BLOCK_BYTE as u64).min(self.payload_len);
    let (bs, be) = aligned_cover(self.payload_abs, block_len);
    let (cs, ce) = aligned_cover(self.payload_abs + self.payload_len, 4);
    vec![
      (hs, (he - hs) as usize),
      (bs, (be - bs) as usize),
      (cs, (ce - cs) as usize),
    ]
  }
}

async fn chunk0_layouts(drives: &[DiskDrive], seg_bytes: u64, obj_key: &str) -> Vec<ShardLayout> {
  let marker = format!("o/{obj_key}/");
  let mut layouts = Vec::with_capacity(drives.len());
  for drive in drives {
    let page = drive
      .store
      .list_page(&ListPageReq::prefix("", 256))
      .await
      .unwrap();
    let key = page
      .item_li
      .iter()
      .map(|item| item.key.clone())
      .find(|key| key.as_str().contains(marker.as_str()))
      .expect("chunk 0 shard object must exist on every drive");
    let entry = drive.store.catalog_entry(&key).await.unwrap();
    let entry = entry.expect("shard catalog entry must exist");
    layouts.push(ShardLayout::from_entry(&entry, seg_bytes));
  }
  layouts
}

#[derive(Debug)]
struct WindowStats {
  logical_bytes: usize,
  range_calls: usize,
  range_bytes: usize,
  vol_calls: usize,
  vol_bytes: usize,
  block_reads: usize,
}

fn assert_window_accounting(
  tc: &TestCluster,
  layouts: &[ShardLayout],
  bitrot: bool,
) -> WindowStats {
  let mut stats = WindowStats {
    logical_bytes: WINDOW_BYTE,
    range_calls: 0,
    range_bytes: 0,
    vol_calls: 0,
    vol_bytes: 0,
    block_reads: 0,
  };
  for (idx, drive) in tc.drives.iter().enumerate().take(DATA_CNT) {
    let label = format!("drive {idx}");
    assert_eq!(drive.get_calls.get(), 0, "{label} must not call full get");
    let calls = drive.range_calls.borrow();
    assert_eq!(
      calls.len(),
      1,
      "{label} must issue one merged read: {calls:?}"
    );
    assert_eq!(
      calls[0].1.off, 0,
      "{label} merged read must start at offset 0"
    );
    let read_len = calls[0].1.len as usize;
    assert_eq!(
      read_len, SHARD_READ_BYTE,
      "{label} must read one 64 KiB window"
    );
    drop(calls);
    let got = drive.range_bytes.get();
    assert_eq!(got, SHARD_READ_BYTE);
    stats.range_calls += 1;
    stats.range_bytes += got;
    let expected_spans = layouts[idx].expected_vol_spans();
    let actual_spans = drive.vol.read_spans.borrow().clone();
    assert_eq!(
      actual_spans, expected_spans,
      "{label} volume reads mismatch"
    );
    for (_, len) in &actual_spans {
      stats.vol_calls += 1;
      stats.vol_bytes += len;
      if *len >= BLOCK_BYTE {
        stats.block_reads += 1;
      }
    }
  }
  for (idx, drive) in tc.drives.iter().enumerate().skip(DATA_CNT) {
    let label = format!("parity drive {idx}");
    assert!(
      drive.range_calls.borrow().is_empty(),
      "{label} must stay idle"
    );
    assert_eq!(drive.get_calls.get(), 0);
    assert!(
      drive.vol.read_spans.borrow().is_empty(),
      "{label} must stay idle"
    );
  }
  assert_eq!(stats.range_calls, DATA_CNT);
  assert_eq!(stats.range_bytes, WINDOW_BYTE);
  assert_eq!(
    stats.block_reads, DATA_CNT,
    "one frame verify per data shard"
  );
  if bitrot {
    assert_eq!(stats.vol_calls, DATA_CNT * 3);
    let limit = DATA_CNT * (BLOCK_BYTE + 16 * 1024);
    assert!(
      stats.vol_bytes <= limit,
      "bitrot read {} exceeds {limit}",
      stats.vol_bytes
    );
  } else {
    let shard_payload: u64 = layouts.iter().take(DATA_CNT).map(|l| l.payload_len).sum();
    assert_eq!(stats.vol_calls, DATA_CNT);
    assert_eq!(shard_payload, 4 * BLOCK_BYTE as u64);
    assert_eq!(shard_payload, 512 * 1024, "four whole 128 KiB shard frames");
    assert!(stats.vol_bytes >= shard_payload as usize);
    let limit = DATA_CNT * (BLOCK_BYTE + 8 * 1024);
    assert!(
      stats.vol_bytes <= limit,
      "whole-frame read {} exceeds {limit}",
      stats.vol_bytes
    );
  }
  stats
}

fn print_breakdown(path: &str, tag: &str, size: usize, bitrot: bool, stats: &WindowStats) {
  let frame_kind = if bitrot {
    "bitrot-block"
  } else {
    "whole-frame"
  };
  println!(
    "[sf04_window] path={path} tag={tag} object={size}B frame={frame_kind} logical={}B \
     drive_range_calls={} drive_range_bytes={}B vol_read_at_calls={} vol_read_bytes={}B \
     block_verify_reads={}",
    stats.logical_bytes,
    stats.range_calls,
    stats.range_bytes,
    stats.vol_calls,
    stats.vol_bytes,
    stats.block_reads
  );
  assert_eq!(stats.logical_bytes, WINDOW_BYTE);
}

async fn check_window(
  tag: &str,
  size: usize,
  seg_bytes: u64,
  bitrot: bool,
  shard_len: u64,
) -> (usize, usize) {
  let payload = payload_pattern(size);
  let tc = TestCluster::ec(tag, seg_bytes).await;
  let key = ObjKey::parse(&format!("sf04/win-{tag}")).unwrap();
  tc.cluster
    .put_ec(&key, &payload, raw_cold_cond())
    .await
    .unwrap();
  let layouts = chunk0_layouts(&tc.drives, seg_bytes, key.as_str()).await;
  for (idx, layout) in layouts.iter().enumerate() {
    assert_eq!(
      layout.payload_len, shard_len,
      "drive {idx} shard length mismatch"
    );
    assert_eq!(
      layout.bitrot, bitrot,
      "drive {idx} bitrot presence mismatch"
    );
  }
  let expected = &payload[..WINDOW_BYTE];

  // Unpinned range_read_ec still resolves metadata exactly once.
  tc.reset_all();
  let got = tc
    .cluster
    .range_read_ec(&key, window_range())
    .await
    .unwrap();
  assert_eq!(got.as_slice(), expected);
  assert_eq!(tc.meta.obj_gets.get(), 1, "one meta.get per range_read_ec");
  let stats = assert_window_accounting(&tc, &layouts, bitrot);
  print_breakdown("range_read_ec", tag, size, bitrot, &stats);

  // Pinned session path reuses the locator and reads the same physical frames.
  tc.reset_all();
  let session = tc.cluster.open_read_session(&key).await.unwrap();
  assert_eq!(
    tc.meta.obj_gets.get(),
    1,
    "one meta.get per open_read_session"
  );
  for drive in &tc.drives {
    assert!(drive.range_calls.borrow().is_empty());
    assert!(drive.vol.read_spans.borrow().is_empty());
  }
  tc.reset_drive_io();
  let got = tc
    .cluster
    .range_read_with_session(&session, window_range())
    .await;
  let got = got.unwrap();
  assert_eq!(got.as_slice(), expected);
  assert_eq!(tc.meta.obj_gets.get(), 1, "session read must reuse locator");
  let stats_session = assert_window_accounting(&tc, &layouts, bitrot);
  print_breakdown("session", tag, size, bitrot, &stats_session);
  (stats.logical_bytes, stats_session.logical_bytes)
}

#[hio::test]
async fn sf04_first_256k_window_reads_each_data_shard_frame_once() {
  assert_eq!(
    check_window("512k", 512 * 1024, 1024 * 1024, false, 128 * 1024).await,
    (WINDOW_BYTE, WINDOW_BYTE)
  );
  assert_eq!(
    check_window("1m", 1024 * 1024, 1024 * 1024, true, 256 * 1024).await,
    (WINDOW_BYTE, WINDOW_BYTE)
  );
  assert_eq!(
    check_window("16m", 16 * 1024 * 1024, 6 * 1024 * 1024, true, 384 * 1024).await,
    (WINDOW_BYTE, WINDOW_BYTE)
  );
}

async fn put_flip_fixture() -> (TestCluster, ObjKey, Vec<u8>, Vec<ShardLayout>) {
  let seg_bytes = 1024 * 1024_u64;
  let payload = payload_pattern(1024 * 1024);
  let tc = TestCluster::ec("flip", seg_bytes).await;
  let key = ObjKey::parse("sf04/win-flip").unwrap();
  tc.cluster
    .put_ec(&key, &payload, raw_cold_cond())
    .await
    .unwrap();
  let layouts = chunk0_layouts(&tc.drives, seg_bytes, key.as_str()).await;
  (tc, key, payload, layouts)
}

#[hio::test]
async fn sf04_bit_flip_recovers_via_parity_and_rejects_beyond_tolerance() {
  let (tc, key, payload, layouts) = put_flip_fixture().await;
  let window = &payload[..WINDOW_BYTE];

  // One hit data shard loses a bit inside its verified 128 KiB block.
  let off0 = layouts[0].payload_abs + 100;
  tc.drives[0].flip_bit(off0).await;
  tc.reset_all();
  let got = tc
    .cluster
    .range_read_ec(&key, window_range())
    .await
    .unwrap();
  assert_eq!(
    got.as_slice(),
    window,
    "single bit flip must recover via parity"
  );

  // Three corrupt data shards exceed the 2 parity shards: strict error, zero bytes.
  let off1 = layouts[1].payload_abs + 200;
  let off2 = layouts[2].payload_abs + 300;
  tc.drives[1].flip_bit(off1).await;
  tc.drives[2].flip_bit(off2).await;
  tc.reset_all();
  let err = tc.cluster.range_read_ec(&key, window_range()).await;
  assert!(err.is_err(), "three corrupt shards must not return bytes");

  // The same over-tolerance corruption is rejected through the pinned session path.
  let session = tc.cluster.open_read_session(&key).await.unwrap();
  let err = tc
    .cluster
    .range_read_with_session(&session, window_range())
    .await;
  assert!(
    err.is_err(),
    "session read must reject unrecoverable shards"
  );
}

#[hio::test]
async fn sf04_short_and_out_of_bounds_reads_never_leak_partial_bytes() {
  let seg_bytes = 1024 * 1024_u64;
  let size = 1024 * 1024_usize;
  let payload = payload_pattern(size);
  let tc = TestCluster::ec("short", seg_bytes).await;
  let key = ObjKey::parse("sf04/win-short").unwrap();
  tc.cluster
    .put_ec(&key, &payload, raw_cold_cond())
    .await
    .unwrap();
  let window = &payload[..WINDOW_BYTE];

  // Tail-crossing requests are rejected before any shard I/O.
  tc.reset_all();
  let tail_req = RangeSpec {
    off: size as u64 - 128,
    len: 4096,
  };
  let err = tc.cluster.range_read_ec(&key, tail_req).await.unwrap_err();
  assert!(
    matches!(err, PoolErr::Obj(ObjErr::InvalidRange)),
    "tail-crossing range_read_ec must return InvalidRange, got {err:?}"
  );
  let session = tc.cluster.open_read_session(&key).await.unwrap();
  let err = tc.cluster.range_read_with_session(&session, tail_req).await;
  assert!(
    matches!(err, Err(ObjErr::InvalidRange)),
    "tail-crossing session read must return InvalidRange, got {err:?}"
  );
  for drive in &tc.drives {
    assert!(drive.range_calls.borrow().is_empty(), "oob reached a drive");
  }

  // A single truncated shard slice is rebuilt from parity, never returned short.
  tc.drives[0].short_read.set(true);
  tc.reset_all();
  let got = tc
    .cluster
    .range_read_ec(&key, window_range())
    .await
    .unwrap();
  assert_eq!(
    got.as_slice(),
    window,
    "one short shard must recover via parity"
  );

  // Three truncated data shards exceed parity tolerance and must fail strictly.
  tc.drives[1].short_read.set(true);
  tc.drives[2].short_read.set(true);
  tc.reset_all();
  let err = tc.cluster.range_read_ec(&key, window_range()).await;
  assert!(
    err.is_err(),
    "three short shards must not return partial bytes"
  );
}

#[hio::test]
async fn sf04_direct_1plus0_rejects_short_range_read() {
  let seg_bytes = 1024 * 1024_u64;
  let data = vec![0x5a_u8; 64 * 1024];
  let tc = TestCluster::direct("direct", seg_bytes).await;
  let key = ObjKey::parse("sf04/win-direct").unwrap();
  let cond = PutCond::if_absent().with_codec(CodecKind::Raw);
  tc.cluster.put_ec(&key, &data, cond).await.unwrap();
  let small = RangeSpec { off: 0, len: 4096 };

  tc.reset_all();
  let got = tc.cluster.range_read_ec(&key, small).await.unwrap();
  assert_eq!(got.as_slice(), &data[..4096]);

  tc.drives[0].short_read.set(true);
  tc.reset_all();
  let err = tc.cluster.range_read_ec(&key, small).await.unwrap_err();
  let expected = SHORT_PREFIX_BYTE as u32;
  assert!(
    matches!(
      err,
      PoolErr::Obj(ObjErr::Corrupt {
        expected: 4096,
        actual
      }) if actual == expected
    ),
    "direct 1+0 short read must surface Corrupt, got {err:?}"
  );
}
