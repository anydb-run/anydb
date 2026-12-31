//! Regression tests for `ST1_14`: MVCC point-prefix filter retention and domain-mismatch
//! conservative fallback in `kv/lsm`.

use core::{
  cell::{Cell, RefCell},
  error::Error,
  future::Future,
};
use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, TinyLfuAdmit, open_region_cache};
use anydb_kv_format::{
  BuiltSst, CodecKind, EntryKind, FilterKeyDomain, FilterPolicy, MIN_BLOCK_SIZE,
  SST_TAIL_PREFETCH_BYTES, SstBuilder, SstMeta, parse_filter_header_key_domain,
};
use anydb_kv_lsm::{CacheHint, LsmCfg, LsmEngine, ScanOpts};
use anydb_mock_cache::{MockCacheCfg, MockHybridCache};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cache::MAX_BLOCK_BYTE;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::{PlatDriver, spawn_local, time::timeout, yield_now};
use hio_cache::{
  AdmissionPicker, BlockKey as HioBlockKey, CacheHint as HioCacheHint, HybridCfg, RegionCfg,
  WritePolicy,
};
use hio_exec::JoinResultExt;
use hio_sync::Notify;
use ihash::HashMap;

mod st1_14_support;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[derive(Clone)]
struct CountingObj {
  inner: MemObjStore,
  range_reads: Rc<Cell<usize>>,
  non_tail_reads: Rc<Cell<usize>>,
  data_reads: Rc<Cell<usize>>,
  gate: Rc<RefCell<GateState>>,
}

impl CountingObj {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      range_reads: Rc::new(Cell::new(0)),
      non_tail_reads: Rc::new(Cell::new(0)),
      data_reads: Rc::new(Cell::new(0)),
      gate: Rc::new(RefCell::new(GateState::default())),
    }
  }

  fn reset(&self) {
    self.range_reads.set(0);
    self.non_tail_reads.set(0);
    self.data_reads.set(0);
  }

  fn set_data_end(&self, data_end_off: u64) {
    self.gate.borrow_mut().gate_below_off = data_end_off;
  }

  fn arm_gate(&self, gate_below_off: u64) {
    let mut gate = self.gate.borrow_mut();
    gate.armed = true;
    gate.gate_below_off = gate_below_off;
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

impl ObjStreamStore for CountingObj {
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

impl ObjStore for CountingObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.range_reads.set(self.range_reads.get() + 1);
    let obj_len = self.inner.head(key).await?.size_byte;
    let end = range.off.saturating_add(u64::from(range.len));
    if end < obj_len {
      self.non_tail_reads.set(self.non_tail_reads.get() + 1);
    }
    let data_end = self.gate.borrow().gate_below_off;
    if data_end > 0 && range.off < data_end && end <= data_end {
      self.data_reads.set(self.data_reads.get() + 1);
    }
    let gated = {
      let mut gate = self.gate.borrow_mut();
      let armed =
        gate.armed && data_end > 0 && range.off < gate.gate_below_off && end <= gate.gate_below_off;
      if armed {
        gate.started += 1;
      }
      armed
    };
    if gated {
      while let Some(notify) = {
        let gate = self.gate.borrow();
        gate
          .armed
          .then(|| gate.release.as_ref().map(Rc::clone))
          .flatten()
      } {
        notify.notified().await;
      }
    }
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }
  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }
  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }
}

fn mock_cache() -> MockHybridCache {
  MockHybridCache::new(MockCacheCfg {
    mem_cap_byte: 8 * 1024 * 1024,
    disk_cap_byte: 16 * 1024 * 1024,
    default_retry_ms: 5,
  })
}
fn intent_key(user_key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + 13);
  out.extend_from_slice(user_key);
  out.resize(user_key.len() + 13, 0);
  out
}

fn mvcc_key(user_key: &[u8], ms: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + 13);
  out.extend_from_slice(user_key);
  out.extend_from_slice(&(!ms).to_be_bytes());
  out.extend_from_slice(&(!0_u32).to_be_bytes());
  out.push(0x01);
  out
}

fn mvcc_end(user_key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + 13);
  out.extend_from_slice(user_key);
  out.resize(user_key.len() + 13, 0xFF);
  out
}

// Prune-free baseline scan options: no prefetch window and no cache admission hint.
fn raw_scan_opts(limit: usize) -> ScanOpts {
  ScanOpts {
    reverse: false,
    limit,
    prefetch_blocks: 0,
    data_cache_hint: CacheHint::Normal,
  }
}

async fn install_ssts(
  shard_id: u64,
  domain: FilterKeyDomain,
  policy: FilterPolicy,
  obj: &CountingObj,
) -> TestResult<LsmEngine<CountingObj, PlatDriver, MockHybridCache>> {
  let mut cfg = LsmCfg::new(shard_id, Epoch(1));
  cfg.filter_key_domain = domain;
  let engine: LsmEngine<CountingObj, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg, obj.clone(), mock_cache()).await?;
  engine
    .put(mvcc_key(b"seed", 1), b"seed_val".to_vec())
    .await?;
  let seed = engine.flush().await?.ok_or("missing seed sst")?;
  let mut out_metas = Vec::with_capacity(12);
  for sst_idx in 0..12_u32 {
    let sst_id = seed.sst_id + 1 + u64::from(sst_idx);
    let mut rows: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(210);
    rows.push((mvcc_key(b"0_anchor", 1), b"anchor-lo".to_vec()));
    for j in 0..200_u32 {
      let uk = format!("pfx:fill_{sst_idx:02}_{j:03}");
      rows.push((mvcc_key(uk.as_bytes(), 50 + u64::from(j)), b"fill".to_vec()));
    }
    match sst_idx {
      3 => {
        rows.push((intent_key(b"pfx:k"), b"lock-k".to_vec()));
        rows.push((mvcc_key(b"pfx:k", 100), b"k-v100".to_vec()));
      }
      5 => {
        rows.push((intent_key(b"pfx:k\0"), b"lock-k0".to_vec()));
        rows.push((mvcc_key(b"pfx:k\0", 200), b"k0-v200".to_vec()));
      }
      7 => {
        rows.push((mvcc_key(b"pfx:k", 300), b"k-v300".to_vec()));
      }
      9 => {
        rows.push((mvcc_key(b"pfx:kb", 150), b"kb-v150".to_vec()));
      }
      _ => {}
    }
    rows.push((mvcc_key(b"z_anchor", 1), b"anchor-hi".to_vec()));
    rows.sort_by(|a, b| domain.cmp_keys(&a.0, &b.0));

    let mut builder = SstBuilder::new(MIN_BLOCK_SIZE)
      .with_level(1)?
      .with_filter_chunk_keys(64)
      .with_key_domain(domain)
      .with_filter_policy(policy)?;
    for (k, v) in &rows {
      builder.push(k, EntryKind::Put, v)?;
    }
    let built = builder.finish()?;
    let f_off = built.footer.filter_off as usize;
    let f_end = f_off + built.footer.filter_len as usize;
    assert_eq!(
      parse_filter_header_key_domain(&built.bytes[f_off..f_end])?,
      domain
    );

    let meta = SstMeta::new(
      sst_id,
      1,
      built.min_key,
      built.max_key,
      built.bytes.len() as u64,
      built.entry_cnt,
      domain,
    );
    let key = ObjKey::parse(&meta.sst_obj_key(shard_id))?;
    obj
      .put(
        &key,
        &built.bytes,
        PutCond::fence(format!("shard:{shard_id}"), Epoch(1)),
      )
      .await?;
    out_metas.push(meta);
  }
  engine.publish_compaction(&[seed.sst_id], out_metas).await?;
  Ok(engine)
}

#[hio::test]
async fn st1_14_point_prefix_scan_matches_omit_filter_with_intents_and_pruning() -> TestResult {
  let obj_filtered = CountingObj::new();
  let filtered = install_ssts(
    140,
    FilterKeyDomain::UserKeyPrefix,
    FilterPolicy::for_level(1),
    &obj_filtered,
  )
  .await?;

  let obj_omit = CountingObj::new();
  let omit = install_ssts(
    141,
    FilterKeyDomain::UserKeyPrefix,
    FilterPolicy::Omit,
    &obj_omit,
  )
  .await?;

  for target in [
    b"pfx:k".as_slice(),
    b"pfx:k\0".as_slice(),
    b"pfx:kb".as_slice(),
  ] {
    let start = intent_key(target);
    let end = mvcc_end(target);
    let got_filtered = filtered
      .scan_latest_by_prefix(target, &start, &end, 2)
      .await?;
    let got_no_hint = filtered
      .scan_with_opts(&start, &end, raw_scan_opts(2))
      .await?;
    let got_omit = omit.scan_with_opts(&start, &end, raw_scan_opts(2)).await?;
    assert_eq!(got_filtered, got_no_hint);
    assert_eq!(got_filtered, got_omit);
  }

  let seek_k_200 = mvcc_key(b"pfx:k", 200);
  let end_k = mvcc_end(b"pfx:k");
  let got_ver = filtered
    .get_latest_by_prefix(b"pfx:k", &seek_k_200, &end_k)
    .await?;
  let expected_ver = omit
    .scan_with_opts(&seek_k_200, &end_k, raw_scan_opts(1))
    .await?
    .into_iter()
    .next();
  assert_eq!(got_ver, expected_ver);
  assert_eq!(got_ver, Some((mvcc_key(b"pfx:k", 100), b"k-v100".to_vec())));

  // Cold negative probe across 12 overlapping SSTs must prune via point filter with zero data reads.
  obj_filtered.reset();
  let absent = b"pfx:k_absent";
  assert_eq!(
    filtered
      .scan_latest_by_prefix(absent, &intent_key(absent), &mvcc_end(absent), 2)
      .await?,
    Vec::new()
  );
  assert_eq!(obj_filtered.non_tail_reads.get(), 0);

  // Warm negative probe must incur zero backend reads.
  obj_filtered.reset();
  assert_eq!(
    filtered
      .get_latest_by_prefix(absent, &mvcc_key(absent, 500), &mvcc_end(absent))
      .await?,
    None
  );
  assert_eq!(obj_filtered.range_reads.get(), 0);

  // Omit-filter baseline produces identical empty result.
  assert_eq!(
    omit
      .scan_latest_by_prefix(absent, &intent_key(absent), &mvcc_end(absent), 2)
      .await?,
    Vec::new()
  );
  Ok(())
}

#[hio::test]
async fn st1_14_full_key_domain_conservatively_reads_intents_and_versions() -> TestResult {
  let obj = CountingObj::new();
  let engine = install_ssts(
    142,
    FilterKeyDomain::FullKey,
    FilterPolicy::for_level(1),
    &obj,
  )
  .await?;

  // Under FullKey domain, scan_latest_by_prefix must disable UserKeyPrefix point pruning
  // and still return intents + MVCC versions without false negatives.
  let rows_k = engine
    .scan_latest_by_prefix(b"pfx:k", &intent_key(b"pfx:k"), &mvcc_end(b"pfx:k"), 6)
    .await?;
  // The raw key range also spans the sibling key `pfx:kb`, whose byte 5 = 'b' sorts before
  // the `0xFF` sentinel bytes of `pfx:k`, so all six entries below appear in FullKey order.
  assert_eq!(
    rows_k,
    vec![
      (intent_key(b"pfx:k"), b"lock-k".to_vec()),
      (intent_key(b"pfx:k\0"), b"lock-k0".to_vec()),
      (mvcc_key(b"pfx:k\0", 200), b"k0-v200".to_vec()),
      (mvcc_key(b"pfx:kb", 150), b"kb-v150".to_vec()),
      (mvcc_key(b"pfx:k", 300), b"k-v300".to_vec()),
      (mvcc_key(b"pfx:k", 100), b"k-v100".to_vec()),
    ]
  );
  let baseline_k = engine
    .scan_with_opts(&intent_key(b"pfx:k"), &mvcc_end(b"pfx:k"), raw_scan_opts(6))
    .await?;
  assert_eq!(rows_k, baseline_k);

  // Empty prefix also falls back conservatively.
  let rows_empty_pfx = engine
    .scan_latest_by_prefix(b"", &intent_key(b"pfx:k"), &mvcc_end(b"pfx:k"), 6)
    .await?;
  assert_eq!(rows_empty_pfx, rows_k);

  let got_ver = engine
    .get_latest_by_prefix(b"pfx:k", &mvcc_key(b"pfx:k", 200), &mvcc_end(b"pfx:k"))
    .await?;
  assert_eq!(got_ver, Some((mvcc_key(b"pfx:k", 100), b"k-v100".to_vec())));
  Ok(())
}

type PickerCache = HybridCache<PlatDriver, CountingPicker<TinyLfuAdmit>>;
type PickerEngine = LsmEngine<CountingObj, PlatDriver, PickerCache>;

thread_local! {
  static ST1_14_DIR_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn unique_dir(tag: &str) -> PathBuf {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let seq = ST1_14_DIR_SEQ.with(|cell| {
    let cur = cell.get();
    cell.set(cur.wrapping_add(1));
    cur
  });
  env::temp_dir().join(format!(
    "anydb-lsm-st1-14-{tag}-{}-{nonce}-{seq}",
    process::id()
  ))
}

async fn wait_until<F: FnMut() -> bool>(mut cond: F) -> TestResult {
  timeout(Duration::from_secs(5), async {
    while !cond() {
      yield_now().await;
    }
  })
  .await?;
  Ok(())
}

#[derive(Default)]
struct GateState {
  armed: bool,
  gate_below_off: u64,
  started: u32,
  release: Option<Rc<Notify>>,
}

#[derive(Clone, Default)]
struct AccessProbe {
  record_calls: Rc<Cell<u64>>,
  admit_calls: Rc<Cell<u64>>,
  counts: Rc<RefCell<HashMap<HioBlockKey, u32>>>,
}

impl AccessProbe {
  fn reset(&self) {
    self.record_calls.set(0);
    self.admit_calls.set(0);
    self.counts.borrow_mut().clear();
  }
}

struct CountingPicker<P> {
  inner: P,
  probe: AccessProbe,
}

impl<P: AdmissionPicker> AdmissionPicker for CountingPicker<P> {
  fn record_access(&self, key: HioBlockKey) {
    let probe = &self.probe;
    probe.record_calls.set(probe.record_calls.get() + 1);
    let mut counts = probe.counts.borrow_mut();
    *counts.entry(key).or_insert(0) += 1;
    self.inner.record_access(key);
  }

  fn admit(&self, key: HioBlockKey, byte_len: usize, hint: HioCacheHint) -> bool {
    let probe = &self.probe;
    probe.admit_calls.set(probe.admit_calls.get() + 1);
    self.inner.admit(key, byte_len, hint)
  }
}

async fn open_picker_cache(dir: &Path, probe: AccessProbe) -> TestResult<PickerCache> {
  fs::create_dir_all(dir)?;
  let driver = hio::try_current_driver().ok_or("missing active hio driver")?;
  let cfg = RegionCfg::new(dir.to_path_buf(), 2, 16 * 1024 * 1024)
    .with_write_buf_byte(0)
    .with_direct(false);
  let disk = open_region_cache(driver, cfg).await?;
  let hcfg = HybridCfg::new(32 * 1024 * 1024).with_write_policy(WritePolicy::WriteOnEviction);
  let picker = CountingPicker {
    inner: TinyLfuAdmit::new(65_536),
    probe,
  };
  Ok(HybridCache::with_cfg(hcfg, disk, picker))
}

async fn open_gated_engine(
  shard_id: u64,
  epoch: u64,
  obj: &CountingObj,
  cache: PickerCache,
) -> TestResult<PickerEngine> {
  let mut cfg = LsmCfg::new(shard_id, Epoch(epoch));
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  Ok(LsmEngine::open_with_cache(cfg, obj.clone(), cache).await?)
}

async fn publish_sst(
  obj: &CountingObj,
  writer: &LsmEngine<CountingObj, PlatDriver, MockHybridCache>,
  shard_id: u64,
  seed_sst_id: u64,
  built: &BuiltSst,
  sst_id: u64,
) -> TestResult<()> {
  let meta = SstMeta::new(
    sst_id,
    1,
    built.min_key.clone(),
    built.max_key.clone(),
    built.bytes.len() as u64,
    built.entry_cnt,
    writer.key_domain(),
  );
  let key = ObjKey::parse(&meta.sst_obj_key(shard_id))?;
  let cond = PutCond::fence(format!("shard:{shard_id}"), Epoch(1));
  st1_14_support::put_bytes_stream(obj, key, cond, &built.bytes).await?;
  writer
    .publish_compaction(&[seed_sst_id], vec![meta])
    .await?;
  Ok(())
}

async fn open_seeded_writer(
  shard_id: u64,
  obj: &CountingObj,
) -> TestResult<(LsmEngine<CountingObj, PlatDriver, MockHybridCache>, u64)> {
  let mut cfg = LsmCfg::new(shard_id, Epoch(1));
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  let writer: LsmEngine<CountingObj, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg, obj.clone(), MockHybridCache::default()).await?;
  writer.put(b"seed".to_vec(), b"s".to_vec()).await?;
  let seed = writer.flush().await?.ok_or("missing seed sst")?;
  Ok((writer, seed.sst_id))
}

struct BigSstInfo {
  first_key: Vec<u8>,
  last_key: Vec<u8>,
  block_cnt: usize,
  filter_off: u64,
  val_len: usize,
}

async fn build_big_sst(shard_id: u64, obj: &CountingObj) -> TestResult<BigSstInfo> {
  let (writer, seed_id) = open_seeded_writer(shard_id, obj).await?;
  // Each value must exceed MIN_BLOCK_SIZE so all 4096 entries flush their own block.
  let val_len = 4200;
  let val = vec![b'v'; val_len];
  let pad = "p".repeat(9);
  let mut builder = SstBuilder::new(MIN_BLOCK_SIZE)
    .with_level(1)?
    .with_compression(CodecKind::Raw)
    .with_index_partition_cfg(usize::MAX, usize::MAX)
    .with_filter_policy(FilterPolicy::FastLocalBloom { bits_per_key: 64 })?;
  for i in 0..4096_u32 {
    let key = format!("k{i:05}:{pad}").into_bytes();
    builder.push(&key, EntryKind::Put, &val)?;
  }
  let built = builder.finish()?;
  assert!(built.footer.filter_len <= MAX_BLOCK_BYTE && built.footer.index_len <= MAX_BLOCK_BYTE);
  let tail_off = (built.bytes.len() as u64).saturating_sub(SST_TAIL_PREFETCH_BYTES as u64);
  assert!(
    built.footer.filter_off < tail_off,
    "filter and index must overflow the 64 KiB tail window"
  );
  let info = BigSstInfo {
    first_key: built.min_key.clone(),
    last_key: built.max_key.clone(),
    block_cnt: built.block_cnt,
    filter_off: built.footer.filter_off,
    val_len,
  };
  publish_sst(obj, &writer, shard_id, seed_id, &built, seed_id + 1).await?;
  writer.close().await?;
  Ok(info)
}

async fn build_small_gated_sst(
  shard_id: u64,
  obj: &CountingObj,
) -> TestResult<(Vec<(Vec<u8>, Vec<u8>)>, u64)> {
  let (writer, seed_id) = open_seeded_writer(shard_id, obj).await?;
  let mut builder = SstBuilder::new(MIN_BLOCK_SIZE)
    .with_level(1)?
    .with_compression(CodecKind::Raw);
  let mut expected = Vec::new();
  for i in 0..16_u32 {
    let key = format!("c{i:03}").into_bytes();
    let val = vec![b'a' + (i % 26) as u8; 2500];
    builder.push(&key, EntryKind::Put, &val)?;
    expected.push((key, val));
  }
  let built = builder.finish()?;
  assert!(built.block_cnt >= 2 && built.block_cnt <= 16);
  let filter_off = built.footer.filter_off;
  publish_sst(obj, &writer, shard_id, seed_id, &built, seed_id + 1).await?;
  writer.close().await?;
  Ok((expected, filter_off))
}

fn assert_cold_single_access(probe: &AccessProbe, block_cnt: usize) {
  let counts = probe.counts.borrow();
  assert_eq!(counts.len(), block_cnt + 3);
  let mut kind_cnt = [0_usize; 4];
  for (key, &cnt) in counts.iter() {
    assert_eq!(cnt, 1, "cold block {key:?} recorded {cnt} accesses");
    kind_cnt[key.block_kind as usize] += 1;
  }
  assert_eq!(kind_cnt, [block_cnt, 1, 1, 1]);
}

#[path = "st1_14_point_filter_test/part2.rs"]
mod part2;
