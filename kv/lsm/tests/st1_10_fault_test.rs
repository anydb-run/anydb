//! Regression tests for ST1_10: bounded origin fallback when discardable cache media fails.
//!
//! Three groups are covered: the zero-capacity "no cache" baseline, a faulty cache (truncated
//! `region_XXXX.acache` files plus a fault-injecting [`BlockCache`]), and authoritative origin
//! failures that must never be swallowed, including cancellation while a load is in flight.

use core::{
  cell::{Cell, RefCell},
  future::Future,
};
use std::{
  env, fs,
  fs::OpenOptions,
  io::Error as StdIoError,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_format::{
  FOOTER_LEN, MIN_BLOCK_SIZE, SST_TAIL_PREFETCH_BYTES, SstFooter, SstIndexRef, SstMeta,
};
use anydb_kv_lsm::{LsmCfg, LsmEngine, LsmErr, ScanOpts};
use anydb_mock_cache::{MockCacheCfg, MockHybridCache};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cache::{
  AdmitDecision, BlockCache, BlockKey, BlockKind, BlockLoader, CacheErr, CacheHint, CacheResult,
  CacheStat,
};
use anydb_spi_obj::{
  DeleteCond, ListCursor, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, ReadPage, ReadPageReq, StreamGetReq, StreamPutInit,
  UnsupportedPinned,
};
use anydb_spi_type::{Epoch, ShardId};
use hio::{PlatDriver, buf::io_align, spawn_local, time::timeout, yield_now};
use hio_buf::AlignedBuf;
use hio_cache::RegionCfg;
use hio_exec::JoinResultExt;
use hio_sync::Notify;

const SHARD: u64 = 91;
const ROW_CNT: u32 = 150;
const MEM_MAX_BYTE: usize = 256 * 1024;
const REGION_BYTE: u64 = 512 * 1024;
const TARGET_KEY: &[u8] = b"row:00042";
const TARGET_VAL: &[u8] = b"value-00042-padding-0123456789";
const FIRST_KEY: &[u8] = b"row:00000";
const SCAN_LO: &[u8] = b"row:00010";
const SCAN_HI: &[u8] = b"row:00120";
const FENCE_EXPECTED: Epoch = Epoch(9);
const FENCE_ACTUAL: Epoch = Epoch(4);

/// Engine backed by the always-miss reference cache.
type BaseEngine = LsmEngine<FaultObjStore, PlatDriver, MockHybridCache>;
/// Engine backed by the real faulty NVMe cache tier.
type BadEngine = LsmEngine<FaultObjStore, PlatDriver>;

/// Zero-capacity cache that never retains a block, modeling the "no cache" reference.
fn empty_cache() -> MockHybridCache {
  MockHybridCache::new(MockCacheCfg {
    mem_cap_byte: 0,
    disk_cap_byte: 0,
    ..MockCacheCfg::default()
  })
}

fn row_key(idx: u32) -> Vec<u8> {
  format!("row:{idx:05}").into_bytes()
}

fn row_val(idx: u32) -> Vec<u8> {
  format!("value-{idx:05}-padding-0123456789").into_bytes()
}

fn scan_opts() -> ScanOpts {
  ScanOpts {
    reverse: false,
    limit: 10,
    prefetch_blocks: 2,
    data_cache_hint: CacheHint::Normal,
  }
}

fn engine_cfg(epoch: u64) -> LsmCfg {
  let mut cfg = LsmCfg::new(SHARD, Epoch(epoch));
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  cfg.memtable_max_byte = 64 * 1024;
  cfg
}

fn temp_dir(tag: &str) -> PathBuf {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-lsm-st1-10-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

/// Truncates every region file so each indexed disk read hits a real OS short read.
fn truncate_region_files(dir: &Path) {
  let align = io_align();
  let mut hit = 0_usize;
  for entry in fs::read_dir(dir).unwrap() {
    let path = entry.unwrap().path();
    if path.to_str().is_some_and(|name| name.ends_with(".acache")) {
      let file = OpenOptions::new().write(true).open(&path).unwrap();
      file.set_len(align as u64 + 16).unwrap();
      hit += 1;
    }
  }
  assert!(hit > 0, "expected region files in {}", dir.display());
}

/// Origin failure kinds injected by [`FaultObjStore::range_read`].
#[derive(Clone, Copy, PartialEq, Eq, Default)]
enum OriginFault {
  #[default]
  None,
  StaleEpoch,
  Io,
}

fn origin_err(fault: OriginFault) -> Option<ObjErr> {
  match fault {
    OriginFault::None => None,
    OriginFault::StaleEpoch => Some(ObjErr::StaleEpoch {
      expected: FENCE_EXPECTED,
      actual: FENCE_ACTUAL,
    }),
    OriginFault::Io => Some(ObjErr::Io(Box::new(StdIoError::other(
      "injected io failure",
    )))),
  }
}

#[derive(Default)]
struct GateState {
  armed: bool,
  started: u32,
  release: Option<Rc<Notify>>,
}

/// Authoritative object store recording every range read and injecting faults on demand.
#[derive(Clone)]
struct FaultObjStore {
  inner: MemObjStore,
  reads: Rc<RefCell<Vec<(String, RangeSpec)>>>,
  fault: Rc<Cell<OriginFault>>,
  gate: Rc<RefCell<GateState>>,
}

impl FaultObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      reads: Rc::new(RefCell::new(Vec::new())),
      fault: Rc::new(Cell::new(OriginFault::None)),
      gate: Rc::new(RefCell::new(GateState::default())),
    }
  }

  fn clear_reads(&self) {
    self.reads.borrow_mut().clear();
  }

  fn reads(&self) -> Vec<(String, RangeSpec)> {
    self.reads.borrow().clone()
  }

  fn read_cnt(&self) -> usize {
    self.reads.borrow().len()
  }

  fn range_read_cnt(&self, off: u64, len: u32) -> usize {
    self
      .reads
      .borrow()
      .iter()
      .filter(|(_, range)| range.off == off && range.len == len)
      .count()
  }

  fn arm_gate(&self) {
    let mut gate = self.gate.borrow_mut();
    gate.armed = true;
    gate.started = 0;
    gate.release = Some(Rc::new(Notify::new()));
  }

  fn gate_started(&self) -> u32 {
    self.gate.borrow().started
  }

  fn release_gate(&self) {
    let release = {
      let mut gate = self.gate.borrow_mut();
      gate.armed = false;
      gate.release.take()
    };
    if let Some(notify) = release {
      notify.notify_waiter_li();
    }
  }
}

impl ObjStore for FaultObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self
      .reads
      .borrow_mut()
      .push((key.as_str().to_owned(), range));
    let gated = {
      let mut gate = self.gate.borrow_mut();
      let armed = gate.armed;
      if armed {
        gate.started += 1;
      }
      armed
    };
    if gated {
      // Re-read the armed flag so a late waiter never misses the broadcast release.
      loop {
        let wait = {
          let gate = self.gate.borrow();
          if gate.armed {
            gate.release.as_ref().map(Rc::clone)
          } else {
            None
          }
        };
        let Some(notify) = wait else { break };
        notify.notified().await;
      }
    }
    if let Some(err) = origin_err(self.fault.get()) {
      return Err(err);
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

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    self.inner.read_page(req).await
  }

  async fn prefix_empty(&self, prefix: &str, start_after: Option<&ListCursor>) -> ObjResult<bool> {
    self.inner.prefix_empty(prefix, start_after).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for FaultObjStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

/// One configured local cache failure, optionally scoped to a single block kind.
struct CacheFault {
  err: CacheErr,
  kind: Option<BlockKind>,
}

fn fault(err: CacheErr) -> Option<CacheFault> {
  Some(CacheFault { err, kind: None })
}

fn kind_fault(err: CacheErr, kind: BlockKind) -> Option<CacheFault> {
  Some(CacheFault {
    err,
    kind: Some(kind),
  })
}

/// Cache double failing configured local operations while sharing one inner hybrid cache.
struct FaultCache {
  inner: Rc<MockHybridCache>,
  get_err: Rc<RefCell<Option<CacheFault>>>,
  load_err: Rc<RefCell<Option<CacheFault>>>,
  invalidate_cnt: Rc<Cell<u32>>,
}

impl FaultCache {
  fn hit(slot: &Rc<RefCell<Option<CacheFault>>>, key: BlockKey) -> Option<CacheErr> {
    let slot = slot.borrow();
    let fault = slot.as_ref()?;
    (fault.kind.is_none_or(|kind| kind == key.kind)).then(|| fault.err.clone())
  }
}

impl BlockCache for FaultCache {
  type Block = <MockHybridCache as BlockCache>::Block;

  async fn get(&self, key: BlockKey) -> CacheResult<Option<Self::Block>> {
    match Self::hit(&self.get_err, key) {
      Some(err) => Err(err),
      None => self.inner.get(key).await,
    }
  }

  async fn get_or_load<L: BlockLoader>(
    &self,
    key: BlockKey,
    loader: &L,
    hint: CacheHint,
  ) -> CacheResult<Self::Block> {
    match Self::hit(&self.load_err, key) {
      Some(err) => Err(err),
      None => self.inner.get_or_load(key, loader, hint).await,
    }
  }

  fn put(&self, key: BlockKey, data: AlignedBuf, hint: CacheHint) -> CacheResult<AdmitDecision> {
    self.inner.put(key, data, hint)
  }

  fn put_slice(&self, key: BlockKey, data: &[u8], hint: CacheHint) -> CacheResult<AdmitDecision> {
    self.inner.put_slice(key, data, hint)
  }

  fn invalidate(&self, key: BlockKey) -> CacheResult<bool> {
    self.invalidate_cnt.set(self.invalidate_cnt.get() + 1);
    self.inner.invalidate(key)
  }

  fn stat(&self) -> CacheStat {
    self.inner.stat()
  }
}

fn duplicate_read_cnt(reads: &[(String, RangeSpec)]) -> usize {
  let mut seen: Vec<(String, u64, u32)> = reads
    .iter()
    .map(|(key, range)| (key.clone(), range.off, range.len))
    .collect();
  let total = seen.len();
  seen.sort();
  seen.dedup();
  total - seen.len()
}

fn assert_bounded(obj: &FaultObjStore, baseline: usize) {
  let reads = obj.read_cnt();
  assert!(
    reads <= baseline,
    "origin reads {reads} exceed baseline {baseline}: {:?}",
    obj.reads()
  );
}

fn fenced() -> LsmErr {
  LsmErr::Fenced {
    expected: FENCE_EXPECTED,
    actual: FENCE_ACTUAL,
  }
}

async fn seed_sst(obj: &FaultObjStore) -> SstMeta {
  let eng: BaseEngine = LsmEngine::open_with_cache(engine_cfg(1), obj.clone(), empty_cache())
    .await
    .unwrap();
  for idx in 0..ROW_CNT {
    eng.put(row_key(idx), row_val(idx)).await.unwrap();
  }
  let sst = eng.flush().await.unwrap().expect("flush must publish");
  eng.close().await.unwrap();
  assert!(sst.size_byte <= SST_TAIL_PREFETCH_BYTES as u64);
  sst
}

async fn open_empty(epoch: u64, obj: &FaultObjStore) -> BaseEngine {
  LsmEngine::open_with_cache(engine_cfg(epoch), obj.clone(), empty_cache())
    .await
    .unwrap()
}

/// Opens a real [`HybridCache`], spills memory to NVMe, then truncates every region file.
///
/// Only the SST footer is re-admitted into memory, so the first post-fault read walks
/// `coalesce_evicted_tail_meta`, the direct `get` path, and the block `get_or_load` path.
async fn open_bad_disk_engine(
  obj: &FaultObjStore,
  epoch: u64,
  sst: &SstMeta,
  tag: &str,
) -> (PathBuf, BadEngine, HybridCache<PlatDriver>) {
  let dir = temp_dir(tag);
  let driver = hio::try_current_driver().expect("active hio driver");
  let disk = open_region_cache(
    driver,
    RegionCfg::new(&dir, 2, REGION_BYTE)
      .with_write_buf_byte(0)
      .with_direct(false),
  )
  .await
  .unwrap();
  let cache = HybridCache::new(MEM_MAX_BYTE, disk);
  let eng = LsmEngine::open(engine_cfg(epoch), obj.clone(), cache.clone())
    .await
    .unwrap();
  let warm = eng.get(TARGET_KEY).await.unwrap();
  assert_eq!(warm.as_deref(), Some(TARGET_VAL));
  cache.set_mem_max_byte(1);
  cache.try_drain_writes().await.unwrap();
  cache.set_mem_max_byte(MEM_MAX_BYTE);

  let sst_key = ObjKey::parse(&sst.sst_obj_key(SHARD)).unwrap();
  let raw = obj.inner.get(&sst_key).await.unwrap().data;
  let footer_off = raw.len() - FOOTER_LEN;
  let footer_key = BlockKey {
    shard: ShardId::new(SHARD),
    sst_id: sst.sst_id,
    block_off: footer_off as u64,
    block_len: FOOTER_LEN as u32,
    kind: BlockKind::Meta,
  };
  cache
    .put(
      footer_key,
      AlignedBuf::from_slice(&raw[footer_off..]),
      CacheHint::MetaHigh,
    )
    .unwrap();
  truncate_region_files(&dir);
  (dir, eng, cache)
}

/// Flips one byte inside the first SST data block so its trailing CRC32C fails on decode.
async fn corrupt_first_data_block(obj: &FaultObjStore, sst: &SstMeta) {
  let sst_key = ObjKey::parse(&sst.sst_obj_key(SHARD)).unwrap();
  let mut raw = obj.inner.get(&sst_key).await.unwrap().data;
  let pos = {
    let footer = SstFooter::decode(&raw[raw.len() - FOOTER_LEN..]).unwrap();
    let idx_off = usize::try_from(footer.index_off).unwrap();
    let idx_end = idx_off + usize::try_from(footer.index_len).unwrap();
    let index = SstIndexRef::decode_checked(&raw[idx_off..idx_end]).unwrap();
    let cursor = index.cursor();
    let (_, handle) = cursor.entry().unwrap();
    usize::try_from(handle.off).unwrap() + 4
  };
  raw[pos] ^= 0xff;
  obj
    .inner
    .put(&sst_key, &raw, PutCond::overwrite())
    .await
    .unwrap();
}

fn assert_fence_preserved(err: &LsmErr) {
  match err {
    LsmErr::Fenced { expected, actual } => {
      assert_eq!((*expected, *actual), (FENCE_EXPECTED, FENCE_ACTUAL));
    }
    LsmErr::Cache(msg) => {
      let detail = format!(
        "fenced: expected >= {}, actual {}",
        FENCE_EXPECTED.0, FENCE_ACTUAL.0
      );
      assert!(msg.contains(detail.as_str()), "fencing detail lost: {msg}");
    }
    other => panic!("unexpected fencing error: {other:?}"),
  }
}

#[hio::test]
async fn st1_10_bad_disk_cache_matches_empty_cache_and_bounds_origin_reads() {
  let obj = FaultObjStore::new();
  let sst = seed_sst(&obj).await;
  let tail_off = sst.size_byte.saturating_sub(SST_TAIL_PREFETCH_BYTES as u64);
  let tail_len = u32::try_from(sst.size_byte - tail_off).unwrap();
  let opts = scan_opts();

  let base = open_empty(2, &obj).await;
  obj.clear_reads();
  let base_get = base.get(TARGET_KEY).await.unwrap();
  assert_eq!(base_get.as_deref(), Some(TARGET_VAL));
  let base_get_reads = obj.read_cnt();
  obj.clear_reads();
  let base_scan = base.scan_coalesced(SCAN_LO, SCAN_HI, opts).await.unwrap();
  assert!(!base_scan.is_empty());
  let base_scan_reads = obj.read_cnt();
  obj.clear_reads();
  let base_pref = base.scan_with_opts(SCAN_LO, SCAN_HI, opts).await.unwrap();
  assert_eq!(base_pref, base_scan);
  let base_pref_reads = obj.read_cnt();

  // Point lookup through the faulty NVMe tier plus coalesce_evicted_tail_meta.
  let (dir_get, bad_get, _c_get) = open_bad_disk_engine(&obj, 3, &sst, "disk-get").await;
  obj.clear_reads();
  let got = bad_get.get(TARGET_KEY).await.unwrap();
  assert_eq!(got.as_deref(), Some(TARGET_VAL));
  assert_eq!(obj.range_read_cnt(tail_off, tail_len), 1);
  assert_eq!(obj.read_cnt(), 2, "tail + data block");
  assert_bounded(&obj, base_get_reads);

  // Coalesced scan walks the direct cache.get paths and admit_or_bypass_slice.
  let (dir_scan, bad_scan, _c_scan) = open_bad_disk_engine(&obj, 4, &sst, "disk-scan").await;
  obj.clear_reads();
  let rows = bad_scan
    .scan_coalesced(SCAN_LO, SCAN_HI, opts)
    .await
    .unwrap();
  assert_eq!(rows, base_scan);
  assert_eq!(obj.range_read_cnt(tail_off, tail_len), 1);
  assert_bounded(&obj, base_scan_reads);

  // Prefetched scan walks fetch_block_with_hint_session.
  let (dir_pref, bad_pref, _c_pref) = open_bad_disk_engine(&obj, 5, &sst, "disk-pref").await;
  obj.clear_reads();
  let rows_pref = bad_pref
    .scan_with_opts(SCAN_LO, SCAN_HI, opts)
    .await
    .unwrap();
  assert_eq!(rows_pref, base_scan);
  assert_eq!(obj.range_read_cnt(tail_off, tail_len), 1);
  assert_bounded(&obj, base_pref_reads);

  for dir in [dir_get, dir_scan, dir_pref] {
    let _ = fs::remove_dir_all(dir);
  }
}

#[hio::test]
async fn st1_10_fault_cache_degrades_and_falls_back_once() {
  let obj = FaultObjStore::new();
  seed_sst(&obj).await;
  let opts = scan_opts();

  let base = open_empty(2, &obj).await;
  obj.clear_reads();
  let base_get = base.get(TARGET_KEY).await.unwrap();
  assert_eq!(base_get.as_deref(), Some(TARGET_VAL));
  let base_get_reads = obj.read_cnt();
  obj.clear_reads();
  let base_scan = base.scan_coalesced(SCAN_LO, SCAN_HI, opts).await.unwrap();
  assert!(!base_scan.is_empty());
  let base_scan_reads = obj.read_cnt();

  let inner = Rc::new(MockHybridCache::default());
  let get_err = Rc::new(RefCell::new(None));
  let load_err = Rc::new(RefCell::new(None));
  let invalidate_cnt = Rc::new(Cell::new(0_u32));
  let cache = FaultCache {
    inner: Rc::clone(&inner),
    get_err: Rc::clone(&get_err),
    load_err: Rc::clone(&load_err),
    invalidate_cnt: Rc::clone(&invalidate_cnt),
  };
  let eng: LsmEngine<FaultObjStore, PlatDriver, FaultCache> =
    LsmEngine::open_with_cache(engine_cfg(3), obj.clone(), cache)
      .await
      .unwrap();

  // 1. Discardable local get_or_load failure falls back to one origin load per window.
  *load_err.borrow_mut() = fault(CacheErr::Internal(Box::from("disk read fault")));
  obj.clear_reads();
  let got = eng.get(TARGET_KEY).await.unwrap();
  assert_eq!(got.as_deref(), Some(TARGET_VAL));
  assert_eq!(obj.read_cnt(), base_get_reads, "one fetch per window");
  assert_eq!(duplicate_read_cnt(&obj.reads()), 0);

  // 2. Authority checksum errors never trigger the direct origin fallback.
  *load_err.borrow_mut() = fault(CacheErr::CorruptChecksum);
  obj.clear_reads();
  let err = eng.get(TARGET_KEY).await.expect_err("checksum");
  assert!(
    matches!(err, LsmErr::Cache(ref msg) if msg.contains("corrupt block checksum")),
    "unexpected err: {err:?}"
  );
  assert_eq!(obj.read_cnt(), 0, "no origin retry for checksum");

  // 3. Direct get failures degrade into misses and invalidate the faulty key.
  *load_err.borrow_mut() = None;
  *get_err.borrow_mut() = fault(CacheErr::CorruptChecksum);
  obj.clear_reads();
  let rows = eng.scan_coalesced(SCAN_LO, SCAN_HI, opts).await.unwrap();
  assert_eq!(rows, base_scan);
  assert!(invalidate_cnt.get() > 0, "faulty key must be invalidated");
  assert_bounded(&obj, base_scan_reads);

  // 4. Key-contract failures from direct get keep propagating.
  let _ = inner.invalidate_shard(ShardId::new(SHARD));
  *get_err.borrow_mut() = fault(CacheErr::InvalidKey);
  let err = eng
    .scan_coalesced(SCAN_LO, SCAN_HI, opts)
    .await
    .expect_err("key contract");
  assert!(
    matches!(err, LsmErr::Cache(ref msg) if msg.contains("invalid block key")),
    "unexpected err: {err:?}"
  );

  // 5. Admission failures bypass the cache with already validated authoritative bytes.
  let _ = inner.invalidate_shard(ShardId::new(SHARD));
  *get_err.borrow_mut() = None;
  *load_err.borrow_mut() = fault(CacheErr::Throttled { retry_ms: 7 });
  obj.clear_reads();
  let rows = eng.scan_coalesced(SCAN_LO, SCAN_HI, opts).await.unwrap();
  assert_eq!(rows, base_scan);
  assert_bounded(&obj, base_scan_reads);
  assert_eq!(duplicate_read_cnt(&obj.reads()), 0);

  // 6. Payload contract failures during slice admission still propagate.
  let _ = inner.invalidate_shard(ShardId::new(SHARD));
  *load_err.borrow_mut() = kind_fault(CacheErr::InvalidKey, BlockKind::Data);
  let err = eng
    .scan_coalesced(SCAN_LO, SCAN_HI, opts)
    .await
    .expect_err("payload contract");
  assert!(
    matches!(err, LsmErr::Cache(ref msg) if msg.contains("invalid block key")),
    "unexpected err: {err:?}"
  );
}

#[hio::test]
async fn st1_10_bad_disk_preserves_authoritative_origin_errors() {
  let obj = FaultObjStore::new();
  let sst = seed_sst(&obj).await;
  let base = open_empty(2, &obj).await;
  let (dir_stale, bad_stale, _c_stale) = open_bad_disk_engine(&obj, 3, &sst, "err-stale").await;
  let (dir_io, bad_io, _c_io) = open_bad_disk_engine(&obj, 4, &sst, "err-io").await;
  let (dir_fmt, bad_fmt, _c_fmt) = open_bad_disk_engine(&obj, 5, &sst, "err-fmt").await;

  // 1. Fencing failure from the origin.
  obj.fault.set(OriginFault::StaleEpoch);
  obj.clear_reads();
  let base_stale = base.get(TARGET_KEY).await.expect_err("fencing");
  assert_eq!(base_stale, fenced());
  let base_stale_reads = obj.read_cnt();
  obj.clear_reads();
  let bad_stale_err = bad_stale.get(TARGET_KEY).await.expect_err("fencing");
  assert_eq!(bad_stale_err, base_stale);
  assert_eq!(obj.read_cnt(), base_stale_reads);

  // 2. Origin I/O failure keeps the bounded retry budget without cache amplification.
  obj.fault.set(OriginFault::Io);
  obj.clear_reads();
  let base_io = base.get(TARGET_KEY).await.expect_err("io");
  let base_io_reads = obj.read_cnt();
  assert!(base_io_reads > 1, "bounded retries: {base_io_reads}");
  obj.clear_reads();
  let bad_io_err = bad_io.get(TARGET_KEY).await.expect_err("io");
  assert_eq!(bad_io_err, base_io);
  assert_eq!(obj.read_cnt(), base_io_reads, "retry budget must hold");

  // 3. Corrupt origin SST block: the authoritative format failure stays verbatim.
  obj.fault.set(OriginFault::None);
  corrupt_first_data_block(&obj, &sst).await;
  obj.clear_reads();
  let base_fmt = base.get(FIRST_KEY).await.expect_err("corrupt block");
  assert!(matches!(base_fmt, LsmErr::Format(_)), "err {base_fmt:?}");
  let base_fmt_reads = obj.read_cnt();
  obj.clear_reads();
  let bad_fmt_err = bad_fmt.get(FIRST_KEY).await.expect_err("corrupt block");
  assert_eq!(bad_fmt_err, base_fmt, "format error must survive");
  assert_bounded(&obj, base_fmt_reads);

  for dir in [dir_stale, dir_io, dir_fmt] {
    let _ = fs::remove_dir_all(dir);
  }
}

#[hio::test]
async fn st1_10_cancel_mid_flight_keeps_origin_failure_bounded() {
  let obj = FaultObjStore::new();
  let sst = seed_sst(&obj).await;
  let base = open_empty(2, &obj).await;
  let (dir, bad, cache) = open_bad_disk_engine(&obj, 3, &sst, "cancel").await;

  obj.fault.set(OriginFault::StaleEpoch);
  obj.clear_reads();
  let base_err = base.get(TARGET_KEY).await.expect_err("fencing");
  assert_eq!(base_err, fenced());

  obj.clear_reads();
  obj.arm_gate();
  let leader_eng = bad.clone();
  let leader = spawn_local(async move { leader_eng.get(TARGET_KEY).await });
  timeout(Duration::from_secs(2), async {
    while obj.gate_started() == 0 {
      yield_now().await;
    }
  })
  .await
  .expect("leader must reach the gated origin read");

  let followers = 4_u64;
  let joins_before = cache.stats().coalesced_join;
  let mut tasks = Vec::with_capacity(followers as usize);
  for _ in 0..followers {
    let eng = bad.clone();
    tasks.push(spawn_local(async move { eng.get(TARGET_KEY).await }));
  }
  timeout(Duration::from_secs(2), async {
    while cache.stats().coalesced_join < joins_before + followers {
      yield_now().await;
    }
  })
  .await
  .expect("followers must coalesce onto the in-flight load");

  // Cancel the leader while its origin read is suspended; one waiter must take over.
  leader.cancel();
  let cancelled = timeout(Duration::from_secs(2), leader)
    .await
    .expect("cancelled leader must finish");
  assert!(cancelled.unwrap_or_cancel().is_none(), "leader cancelled");
  timeout(Duration::from_secs(2), async {
    while obj.gate_started() < 2 {
      yield_now().await;
    }
  })
  .await
  .expect("a waiter must take over the cancelled leader");
  assert_eq!(obj.gate_started(), 2, "one replacement read");

  obj.release_gate();
  for task in tasks {
    let res = timeout(Duration::from_secs(2), task)
      .await
      .expect("follower must not hang")
      .expect("follower join");
    let err = res.expect_err("fencing must reach every waiter");
    assert_fence_preserved(&err);
  }
  assert_eq!(obj.read_cnt(), 2, "cancelled plus replacement read");
  let _ = fs::remove_dir_all(&dir);
}
