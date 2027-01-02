//! Regression tests for GV6_64, GV6_55 (WAL truncation), GV7_36, and GV7_37.

use core::{cell::RefCell, error::Error, future::Future};
use std::rc::Rc;

use anydb_kv_format::{CodecKind, FilterKeyDomain, FormatErr, WalOp, encode_wal_frame_ref};
use anydb_kv_lsm::{
  CacheHint, DurabilityMode, LsmCfg, LsmEngine, LsmErr, ScanOpts, SharedWalSegCache, wal_key_str,
};
use anydb_mock_cache::{MockCacheCfg, MockHybridCache};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cache::{
  AdmitDecision, BlockCache, BlockKey, BlockKind, BlockLoader, CacheResult, CacheStat,
};
use anydb_spi_obj::{
  CodecKind as ObjCodecKind, DeleteCond, FenceReq, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta,
  ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit,
  UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::PlatDriver;
use hio_buf::AlignedBuf;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[derive(Clone, Default)]
struct SpyObj {
  inner: MemObjStore,
  range_reads: Rc<RefCell<Vec<(String, u64, u32)>>>,
  floor_fences: Rc<RefCell<Vec<Option<FenceReq>>>>,
}

impl ObjStreamStore for SpyObj {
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

impl ObjStore for SpyObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().ends_with("/next_sst_id") {
      self.floor_fences.borrow_mut().push(cond.fence.clone());
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self
      .range_reads
      .borrow_mut()
      .push((key.as_str().to_owned(), range.off, range.len));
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

#[derive(Clone)]
struct SpyCache {
  inner: Rc<MockHybridCache>,
  get_kinds: Rc<RefCell<Vec<BlockKind>>>,
  get_or_load_kinds: Rc<RefCell<Vec<BlockKind>>>,
  put_slice_kinds: Rc<RefCell<Vec<BlockKind>>>,
}

impl SpyCache {
  fn new() -> Self {
    Self {
      inner: Rc::new(MockHybridCache::new(MockCacheCfg::default())),
      get_kinds: Rc::new(RefCell::new(Vec::new())),
      get_or_load_kinds: Rc::new(RefCell::new(Vec::new())),
      put_slice_kinds: Rc::new(RefCell::new(Vec::new())),
    }
  }

  fn clear_spies(&self) {
    self.get_kinds.borrow_mut().clear();
    self.get_or_load_kinds.borrow_mut().clear();
    self.put_slice_kinds.borrow_mut().clear();
  }
}

impl BlockCache for SpyCache {
  type Block = <MockHybridCache as BlockCache>::Block;

  async fn get(&self, key: BlockKey) -> CacheResult<Option<Self::Block>> {
    self.get_kinds.borrow_mut().push(key.kind);
    self.inner.get(key).await
  }

  async fn get_or_load<L: BlockLoader>(
    &self,
    key: BlockKey,
    loader: &L,
    hint: CacheHint,
  ) -> CacheResult<Self::Block> {
    self.get_or_load_kinds.borrow_mut().push(key.kind);
    self.inner.get_or_load(key, loader, hint).await
  }

  fn put(&self, key: BlockKey, data: AlignedBuf, hint: CacheHint) -> CacheResult<AdmitDecision> {
    self.inner.put(key, data, hint)
  }

  fn put_slice(&self, key: BlockKey, data: &[u8], hint: CacheHint) -> CacheResult<AdmitDecision> {
    self.put_slice_kinds.borrow_mut().push(key.kind);
    self.inner.put_slice(key, data, hint)
  }

  fn invalidate(&self, key: BlockKey) -> CacheResult<bool> {
    self.inner.invalidate(key)
  }

  fn stat(&self) -> CacheStat {
    self.inner.stat()
  }
}

#[hio::test]
async fn gv6_64_adaptive_lookahead_and_low_bypass_coalesced_scan() -> TestResult {
  let obj = SpyObj::default();
  let mut wcfg = LsmCfg::new(640, Epoch(1));
  wcfg.block_size_byte = 4096;
  wcfg.l0_compression = Some(CodecKind::Raw);
  wcfg.memtable_max_byte = 4 * 1024 * 1024;
  let writer = LsmEngine::<_, PlatDriver, _>::open_with_cache(
    wcfg,
    obj.clone(),
    MockHybridCache::new(MockCacheCfg::default()),
  )
  .await?;
  let mut expected = Vec::new();
  for i in 0..96_u32 {
    let k = format!("k:{i:04}").into_bytes();
    let v = vec![b'a' + (i % 26) as u8; 1500];
    writer.put(k.clone(), v.clone()).await?;
    expected.push((k, v));
  }
  let meta = writer.flush().await?.ok_or("expected flushed SST")?;
  writer.close().await?;

  // 1. Cold coalesced scan ramps lookahead 16 -> 32 so 48 blocks finish in <= 2 data range_reads.
  let mut rcfg = LsmCfg::new(640, Epoch(2));
  rcfg.block_size_byte = 4096;
  let spy_cache = SpyCache::new();
  let reader =
    LsmEngine::<_, PlatDriver, _>::open_with_cache(rcfg, obj.clone(), spy_cache.clone()).await?;
  obj.range_reads.borrow_mut().clear();
  let opts = ScanOpts {
    reverse: false,
    limit: usize::MAX,
    prefetch_blocks: 4,
    data_cache_hint: CacheHint::Normal,
  };
  let rows = reader.scan_coalesced(b"", b"", opts).await?;
  assert_eq!(rows, expected);
  let tail_off = meta.size_byte.saturating_sub(64 * 1024);
  let data_reads = obj
    .range_reads
    .borrow()
    .iter()
    .filter(|(k, off, _)| k.contains("/sst/") && *off != tail_off)
    .count();
  assert!(
    (1..=2).contains(&data_reads),
    "expected adaptive 16->32 lookahead to issue <= 2 data range_reads, got {data_reads}"
  );
  reader.close().await?;

  // 2. LowBypass coalesced scan returns exact rows via SharedWindow without admitting Data blocks.
  let mut bcfg = LsmCfg::new(640, Epoch(3));
  bcfg.block_size_byte = 4096;
  let bypass_cache = SpyCache::new();
  let bypass_reader =
    LsmEngine::<_, PlatDriver, _>::open_with_cache(bcfg, obj.clone(), bypass_cache.clone()).await?;
  let bypass_opts = ScanOpts {
    reverse: false,
    limit: usize::MAX,
    prefetch_blocks: 4,
    data_cache_hint: CacheHint::LowBypass,
  };
  let bypass_rows = bypass_reader.scan_coalesced(b"", b"", bypass_opts).await?;
  assert_eq!(bypass_rows, expected);
  assert!(
    !bypass_cache
      .put_slice_kinds
      .borrow()
      .contains(&BlockKind::Data),
    "LowBypass coalesced scan must not admit sibling Data blocks into cache"
  );
  bypass_reader.close().await?;
  Ok(())
}

#[hio::test]
async fn gv6_55_truncate_wal_before_streams_across_pages() -> TestResult {
  let obj = MemObjStore::new();
  let mut cfg = LsmCfg::new(55, Epoch(1));
  cfg.durability = DurabilityMode::SyncWal;
  cfg.memtable_max_byte = 4 * 1024 * 1024;
  let eng = LsmEngine::<_, PlatDriver, _>::open_with_cache(
    cfg,
    obj.clone(),
    MockHybridCache::new(MockCacheCfg::default()),
  )
  .await?;
  for i in 0..80_u32 {
    eng
      .put(format!("wal:{i:04}").into_bytes(), vec![b'x'; 32])
      .await?;
  }
  let _ = eng.flush().await?.ok_or("expected flushed SST")?;
  assert_eq!(eng.manifest_snapshot().wal_flushed_seq, 80);

  let deleted = eng.truncate_wal_before(71).await?;
  assert_eq!(deleted, 70);
  let window = eng.list_wal_window_meta().await?;
  let remaining: Vec<u64> = window.sealed_seg_li.iter().map(|&(seq, _)| seq).collect();
  assert_eq!(remaining, (71..=80).collect::<Vec<_>>());
  eng.close().await?;
  Ok(())
}

#[hio::test]
async fn gv7_37_read_wal_segment_validates_before_caching() -> TestResult {
  let obj = MemObjStore::new();
  let wal_cache = SharedWalSegCache::default();
  let mut cfg = LsmCfg::new(37, Epoch(1));
  cfg.wal_seg_cache = Some(wal_cache.clone());
  let eng = LsmEngine::<_, PlatDriver, _>::open_with_cache(
    cfg,
    obj.clone(),
    MockHybridCache::new(MockCacheCfg::default()),
  )
  .await?;

  // Store a CRC-valid WAL frame whose embedded seq (9) mismatches its object key seq (1).
  let bad_bytes = encode_wal_frame_ref(9, &[WalOp::put(b"k".to_vec(), b"v".to_vec())])?;
  let key = ObjKey::parse(&wal_key_str(37, 1))?;
  let _ = obj.put(&key, &bad_bytes, PutCond::default()).await?;

  let err = eng
    .read_wal_segment(1, &key)
    .await
    .err()
    .ok_or("expected WalSequence error on mismatched frame seq")?;
  assert!(
    matches!(
      err,
      LsmErr::WalSequence {
        expected: 1,
        actual: 9
      }
    ),
    "unexpected error: {err:?}"
  );
  assert_eq!(
    eng.wal_cache_stats().cached_segs,
    0,
    "invalid WAL segment must not poison SharedWalSegCache"
  );

  // Truncated tail (< 32B trailing garbage) and non-monotonic cross-frame seq must fail closed.
  let f1 = encode_wal_frame_ref(1, &[WalOp::put(b"k1".to_vec(), b"v1".to_vec())])?;
  let mut torn = f1.clone();
  torn.extend_from_slice(&[0xAA; 12]);
  let _ = obj.put(&key, &torn, PutCond::default()).await?;
  let torn_err = eng
    .read_wal_segment(1, &key)
    .await
    .err()
    .ok_or("expected Truncated error on torn sealed WAL tail")?;
  assert!(
    matches!(torn_err, LsmErr::Format(FormatErr::Truncated)),
    "unexpected torn tail error: {torn_err:?}"
  );

  let mut non_mono = f1;
  non_mono.extend_from_slice(&encode_wal_frame_ref(
    1,
    &[WalOp::put(b"k2".to_vec(), b"v2".to_vec())],
  )?);
  let _ = obj.put(&key, &non_mono, PutCond::default()).await?;
  let non_mono_err = eng
    .read_wal_segment(1, &key)
    .await
    .err()
    .ok_or("expected InvalidBlock error on non-monotonic cross-frame WAL seq")?;
  assert!(
    matches!(non_mono_err, LsmErr::Format(FormatErr::InvalidBlock(_))),
    "unexpected non-monotonic error: {non_mono_err:?}"
  );

  // Empty sealed WAL object must also fail closed without entering SharedWalSegCache.
  let _ = obj.put(&key, &[], PutCond::default()).await?;
  let empty_err = eng
    .read_wal_segment(1, &key)
    .await
    .err()
    .ok_or("expected Truncated error on empty sealed WAL")?;
  assert!(
    matches!(empty_err, LsmErr::Format(FormatErr::Truncated)),
    "unexpected empty sealed WAL error: {empty_err:?}"
  );
  assert_eq!(eng.wal_cache_stats().cached_segs, 0);

  // Boundary segment inspection in truncate_wal_before must fail closed on torn sealed WAL.
  let eng_trunc = LsmEngine::<_, PlatDriver, _>::open_with_cache(
    LsmCfg::new(38, Epoch(1)),
    obj.clone(),
    MockHybridCache::new(MockCacheCfg::default()),
  )
  .await?;
  let _ = eng_trunc.put(b"a".to_vec(), b"1".to_vec()).await?;
  let _ = eng_trunc.put(b"b".to_vec(), b"2".to_vec()).await?;
  let _ = eng_trunc.flush_wal().await?;
  let _ = eng_trunc.put(b"c".to_vec(), b"3".to_vec()).await?;
  let _ = eng_trunc.flush_wal().await?;
  let _ = eng_trunc.flush().await?;
  let seg_key = ObjKey::parse(&wal_key_str(38, 1))?;
  let orig_seg = obj.get(&seg_key).await?;
  let mut bad_seg = orig_seg.data.clone();
  bad_seg.extend_from_slice(&[0x55; 8]);
  let _ = obj
    .put(
      &seg_key,
      &bad_seg,
      PutCond::if_version(orig_seg.meta.version).with_fence("shard:38", Epoch(1)),
    )
    .await?;
  let trunc_err = eng_trunc
    .truncate_wal_before(2)
    .await
    .err()
    .ok_or("expected Truncated error in truncate_wal_before")?;
  assert!(
    matches!(trunc_err, LsmErr::Format(FormatErr::Truncated)),
    "unexpected truncate_wal_before error: {trunc_err:?}"
  );

  eng_trunc.close().await?;
  eng.close().await?;
  Ok(())
}

#[hio::test]
async fn gv7_36_compaction_floor_uses_fence_and_rejects_u64_overflow() -> TestResult {
  // 1. Overflow on next_sst_id must return an error instead of saturating and reusing u64::MAX.
  let overflow_obj = MemObjStore::new();
  let overflow_key = ObjKey::parse("compactions/36/next_sst_id")?;
  let _ = overflow_obj
    .put(
      &overflow_key,
      &(u64::MAX - 4).to_be_bytes(),
      PutCond::default().with_codec(ObjCodecKind::Raw),
    )
    .await?;
  let open_err = LsmEngine::<_, PlatDriver, _>::open_with_cache(
    LsmCfg::new(36, Epoch(1)),
    overflow_obj,
    MockHybridCache::new(MockCacheCfg::default()),
  )
  .await
  .err()
  .ok_or("u64::MAX next_sst_id overflow must fail closed")?;
  assert!(
    matches!(open_err, LsmErr::Format(_)),
    "expected FormatErr on overflow, got {open_err:?}"
  );

  // 2. Normal floor advancement must include PutCond.fence(scope, epoch).
  let spy_obj = SpyObj::default();
  let floor_key = ObjKey::parse("compactions/360/next_sst_id")?;
  let _ = spy_obj
    .inner
    .put(
      &floor_key,
      &100_u64.to_be_bytes(),
      PutCond::default().with_codec(ObjCodecKind::Raw),
    )
    .await?;
  let eng = LsmEngine::<_, PlatDriver, _>::open_with_cache(
    LsmCfg::new(360, Epoch(5)),
    spy_obj.clone(),
    MockHybridCache::new(MockCacheCfg::default()),
  )
  .await?;
  assert_eq!(
    spy_obj.floor_fences.borrow().as_slice(),
    &[Some(FenceReq::new("shard:360", Epoch(5)))]
  );
  eng.close().await?;

  // 3. Corrupt/truncated next_sst_id byte width fails closed with FormatErr.
  let bad_obj = MemObjStore::new();
  let bad_key = ObjKey::parse("compactions/361/next_sst_id")?;
  let _ = bad_obj
    .put(
      &bad_key,
      &[1, 2, 3, 4],
      PutCond::default().with_codec(ObjCodecKind::Raw),
    )
    .await?;
  let bad_err = LsmEngine::<_, PlatDriver, _>::open_with_cache(
    LsmCfg::new(361, Epoch(1)),
    bad_obj,
    MockHybridCache::new(MockCacheCfg::default()),
  )
  .await
  .err()
  .ok_or("corrupt next_sst_id width must fail closed")?;
  assert!(
    matches!(bad_err, LsmErr::Format(_)),
    "expected FormatErr on corrupt next_sst_id width, got {bad_err:?}"
  );
  Ok(())
}

fn encode_mvcc_probe_key(user_key: &[u8], ts: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + 13);
  out.extend_from_slice(user_key);
  out.extend_from_slice(&(!ts).to_be_bytes());
  out.extend_from_slice(&(!0_u32).to_be_bytes());
  out.push(0x01);
  out
}

fn encode_mvcc_probe_end(user_key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + 13);
  out.extend_from_slice(user_key);
  out.extend_from_slice(&[0xFF; 13]);
  out
}

#[hio::test]
async fn r3_cached_user_key_prefix_probe_hits_short_key_without_second_index_read() -> TestResult {
  let obj = SpyObj::default();
  let spy_cache = SpyCache::new();
  let mut cfg = LsmCfg::new(641, Epoch(1));
  cfg.durability = DurabilityMode::AsyncBatch;
  cfg.filter_key_domain = FilterKeyDomain::UserKeyPrefix;
  let eng =
    LsmEngine::<_, PlatDriver, _>::open_with_cache(cfg, obj.clone(), spy_cache.clone()).await?;

  // Use short <= 13-byte user keys (e.g. `b"k1"`, 2 bytes) that would collapse to empty if
  // `may_contain(prefix)` mistakenly stripped 13 MVCC suffix bytes.
  let ops = vec![
    WalOp::put(encode_mvcc_probe_key(b"a0", 10), b"va".to_vec()),
    WalOp::put(encode_mvcc_probe_key(b"k1", 20), b"v-k1".to_vec()),
    WalOp::put(encode_mvcc_probe_key(b"z9", 10), b"vz".to_vec()),
  ];
  let _ = eng.write_batch(ops, None).await?;
  let _ = eng.flush().await?.ok_or("expected flushed SST")?;

  // First query populates Footer/Filter/Index/Data into SpyCache.
  let hit_seek = encode_mvcc_probe_key(b"k1", 100);
  let hit_end = encode_mvcc_probe_end(b"k1");
  let first = eng.get_latest_by_prefix(b"k1", &hit_seek, &hit_end).await?;
  assert_eq!(
    first.as_ref().map(|(_, v)| v.as_slice()),
    Some(b"v-k1".as_slice())
  );

  // Second query on cached Filter + Index must hit `b"k1"` cleanly and reuse preloaded Index
  // without issuing a fallback `fetch_block_with_hint(BlockKind::Index)` (`get_or_load`).
  obj.range_reads.borrow_mut().clear();
  spy_cache.clear_spies();
  let warm_hit = eng.get_latest_by_prefix(b"k1", &hit_seek, &hit_end).await?;
  assert_eq!(
    warm_hit.as_ref().map(|(_, v)| v.as_slice()),
    Some(b"v-k1".as_slice())
  );
  assert!(obj.range_reads.borrow().is_empty());
  assert!(
    !spy_cache
      .get_or_load_kinds
      .borrow()
      .contains(&BlockKind::Index),
    "cached Filter+Index hit must not trigger fallback Index get_or_load: {:?}",
    spy_cache.get_or_load_kinds.borrow()
  );
  let idx_gets = spy_cache
    .get_kinds
    .borrow()
    .iter()
    .filter(|&&k| k == BlockKind::Index)
    .count();
  assert_eq!(idx_gets, 1, "expected exactly 1 Index cache lookup on hit");

  // Absent short <= 13-byte user key must short-circuit on cached Filter without touching Index.
  obj.range_reads.borrow_mut().clear();
  spy_cache.clear_spies();
  let miss_seek = encode_mvcc_probe_key(b"m5", 100);
  let miss_end = encode_mvcc_probe_end(b"m5");
  let miss = eng
    .get_latest_by_prefix(b"m5", &miss_seek, &miss_end)
    .await?;
  assert_eq!(miss, None);
  assert!(obj.range_reads.borrow().is_empty());
  assert!(
    !spy_cache.get_kinds.borrow().contains(&BlockKind::Index),
    "cached negative Filter probe must skip Index lookup"
  );
  {
    let miss_loads = spy_cache.get_or_load_kinds.borrow();
    assert!(
      !miss_loads.contains(&BlockKind::Index)
        && !miss_loads.contains(&BlockKind::Filter)
        && !miss_loads.contains(&BlockKind::Data),
      "cached negative Filter probe must not load Filter/Index/Data: {:?}",
      miss_loads.as_slice()
    );
  }

  eng.close().await?;
  Ok(())
}

#[hio::test]
async fn gv6_55_truncate_wal_before_rejects_mismatched_first_seq_without_deleting() -> TestResult {
  let obj = MemObjStore::new();
  let mut cfg = LsmCfg::new(56, Epoch(1));
  cfg.durability = DurabilityMode::SyncWal;
  cfg.memtable_max_byte = 4 * 1024 * 1024;
  let eng = LsmEngine::<_, PlatDriver, _>::open_with_cache(
    cfg,
    obj.clone(),
    MockHybridCache::new(MockCacheCfg::default()),
  )
  .await?;

  for i in 1..=4_u32 {
    eng
      .put(format!("k{i}").into_bytes(), vec![b'v'; 16])
      .await?;
  }
  let _ = eng.flush().await?.ok_or("expected flushed SST")?;
  assert_eq!(eng.manifest_snapshot().wal_flushed_seq, 4);

  // Overwrite boundary segment `wal/4` with a CRC-valid frame whose internal seq (1)
  // mismatches its object key seq (`4`), so naive last_seq (1 < 5) would falsely delete it.
  let seg1_key = ObjKey::parse(&wal_key_str(56, 1))?;
  let seg4_key = ObjKey::parse(&wal_key_str(56, 4))?;
  let bad_payload = encode_wal_frame_ref(1, &[WalOp::put(b"k4".to_vec(), b"bad".to_vec())])?;
  let seg4_meta = obj.head(&seg4_key).await?;
  let _ = obj
    .put(
      &seg4_key,
      &bad_payload,
      PutCond::if_version(seg4_meta.version).with_fence("shard:56", Epoch(1)),
    )
    .await?;

  let err = eng
    .truncate_wal_before(5)
    .await
    .err()
    .ok_or("mismatched first_seq at boundary segment must fail closed")?;
  assert!(
    matches!(
      err,
      LsmErr::WalSequence {
        expected: 4,
        actual: 1
      }
    ),
    "expected WalSequence(4, 1), got {err:?}"
  );
  assert!(
    obj.get(&seg4_key).await.is_ok(),
    "mismatched wal/4 must not be deleted"
  );
  assert!(
    obj.get(&seg1_key).await.is_ok(),
    "prior segment must remain intact on error"
  );

  // Also reject non-contiguous internal frame sequences (4 followed by 6, gap at 5) on `wal/4`.
  let mut gapped = encode_wal_frame_ref(4, &[WalOp::put(b"k4".to_vec(), b"ok".to_vec())])?;
  gapped.extend_from_slice(&encode_wal_frame_ref(
    6,
    &[WalOp::put(b"k6".to_vec(), b"gap".to_vec())],
  )?);
  let seg4_ver = obj.head(&seg4_key).await?.version;
  let _ = obj
    .put(
      &seg4_key,
      &gapped,
      PutCond::if_version(seg4_ver).with_fence("shard:56", Epoch(1)),
    )
    .await?;
  let gap_err = eng
    .truncate_wal_before(5)
    .await
    .err()
    .ok_or("non-contiguous WAL segment must fail closed")?;
  assert!(
    matches!(
      gap_err,
      LsmErr::WalSequence {
        expected: 5,
        actual: 6
      }
    ),
    "expected WalSequence(5, 6), got {gap_err:?}"
  );
  assert!(
    obj.get(&seg4_key).await.is_ok(),
    "gapped wal/4 must not be deleted"
  );

  eng.close().await?;
  Ok(())
}
