use core::future::Future;
use std::{
  cell::{Cell, RefCell},
  collections::BTreeMap,
  env, fs, process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_format::MIN_BLOCK_SIZE;
use anydb_kv_lsm::{CacheHint, LsmCfg, LsmEngine, LsmErr, ScanOpts};
use anydb_mock_cache::MockHybridCache;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cache::{
  AdmitDecision, BlockCache, BlockKey, BlockLoader, CacheErr, CacheResult, CacheStat,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::{PlatDriver, buf::io_align, spawn_local, yield_now};
use hio_buf::AlignedBuf;
use hio_cache::RegionCfg;

type ReadLog = Rc<RefCell<Vec<(String, RangeSpec)>>>;
type KvPairs = Vec<(Vec<u8>, Vec<u8>)>;

#[derive(Clone, Default)]
struct CountingObjStore {
  inner: MemObjStore,
  range_reads: ReadLog,
  yield_range_read: Rc<Cell<bool>>,
}

impl CountingObjStore {
  fn clear_reads(&self) {
    self.range_reads.borrow_mut().clear();
  }

  fn reads(&self) -> Vec<(String, RangeSpec)> {
    self.range_reads.borrow().clone()
  }
}

impl ObjStreamStore for CountingObjStore {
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

impl ObjStore for CountingObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.range_reads.borrow_mut().push((key.to_string(), range));
    if self.yield_range_read.get() {
      yield_now().await;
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

#[hio::test]
async fn k06_cold_get_coalesces_tail_to_two_origin_reads_and_warm_zero() {
  let obj = CountingObjStore::default();
  let mut cfg = LsmCfg::new(61, Epoch(1));
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  cfg.memtable_max_byte = 64 * 1024;

  let lsm: LsmEngine<CountingObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg, obj.clone(), MockHybridCache::default())
      .await
      .unwrap();

  for i in 0..150_u32 {
    let k = format!("row:{i:05}");
    let v = format!("value-{i:05}-padding-0123456789");
    lsm.put(k.into_bytes(), v.into_bytes()).await.unwrap();
  }
  let sst = lsm.flush().await.unwrap().unwrap();
  assert!(sst.size_byte <= 64 * 1024);

  obj.clear_reads();
  let got = lsm.get(b"row:00042").await.unwrap();
  assert_eq!(
    got.as_deref(),
    Some(b"value-00042-padding-0123456789".as_slice())
  );

  let cold_reads = obj.reads();
  assert_eq!(
    cold_reads.len(),
    2,
    "expected 1 coalesced tail read + 1 data block read, got {cold_reads:?}"
  );
  assert!(cold_reads[0].1.len <= 64 * 1024);
  assert_eq!(lsm.cache_stat().misses, 2);
  assert_eq!(lsm.cache_stat().hits, 0);

  obj.clear_reads();
  let got_warm = lsm.get(b"row:00042").await.unwrap();
  assert_eq!(got_warm, got);
  assert!(obj.reads().is_empty());
  assert_eq!(lsm.cache_stat().misses, 2);
  assert!(lsm.cache_stat().hits >= 4);
}

#[hio::test]
async fn k06_tail_out_of_window_filter_falls_back_to_separate_fetch() {
  let obj = CountingObjStore::default();
  let mut cfg = LsmCfg::new(62, Epoch(1));
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  cfg.memtable_max_byte = 32 * 1024 * 1024;

  let lsm: LsmEngine<CountingObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg, obj.clone(), MockHybridCache::default())
      .await
      .unwrap();

  // Populate enough distinct keys so the uncompressed filter exceeds the 64 KiB tail window,
  // forcing an out-of-window origin range_read fallback after footer discovery.
  let mut target = Vec::new();
  let pad_val = b"vvvvvvvvvvvv".to_vec();
  for i in 0..55_000_u32 {
    let salt = i.wrapping_mul(2_654_435_761);
    let k = format!("{salt:08x}-{i:06}-key").into_bytes();
    if i == 30_000 {
      target = k.clone();
    }
    lsm.put(k, pad_val.clone()).await.unwrap();
  }
  let sst = lsm.flush().await.unwrap().unwrap();
  assert!(sst.size_byte > 200 * 1024);

  obj.clear_reads();
  let got = lsm.get(&target).await.unwrap();
  assert_eq!(got.as_deref(), Some(pad_val.as_slice()));

  let reads = obj.reads();
  assert!(
    reads.len() >= 3,
    "out-of-window section must fall back to separate origin fetch, got {reads:?}"
  );

  let missing = format!("{:08x}-{:06}-key", 0_u32, 999_999);
  assert_eq!(lsm.get(missing.as_bytes()).await.unwrap(), None);
}

#[hio::test]
async fn k07_streaming_scan_bidirectional_exactness_and_tombstone_collapse() {
  let obj = CountingObjStore::default();
  let mut cfg = LsmCfg::new(71, Epoch(1));
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  cfg.memtable_max_byte = 64 * 1024;

  let lsm: LsmEngine<CountingObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg, obj, MockHybridCache::default())
      .await
      .unwrap();
  let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();

  // Batch 1 (SST 1)
  for i in (0..120_u32).step_by(2) {
    let k = format!("k:{i:04}").into_bytes();
    let v = format!("v1:{i:04}").into_bytes();
    lsm.put(k.clone(), v.clone()).await.unwrap();
    oracle.insert(k, v);
  }
  lsm.flush().await.unwrap();

  // Batch 2 (SST 2): overwrite some keys and insert odd keys + deletes
  for i in 20..100_u32 {
    let k = format!("k:{i:04}").into_bytes();
    if i % 5 == 0 {
      lsm.delete(k.clone()).await.unwrap();
      oracle.remove(&k);
    } else {
      let v = format!("v2:{i:04}").into_bytes();
      lsm.put(k.clone(), v.clone()).await.unwrap();
      oracle.insert(k, v);
    }
  }
  lsm.flush().await.unwrap();

  // Batch 3 (active MemTable): resurrect k:0025 and delete k:0042
  lsm
    .put(b"k:0025".to_vec(), b"v3:resurrected".to_vec())
    .await
    .unwrap();
  oracle.insert(b"k:0025".to_vec(), b"v3:resurrected".to_vec());
  lsm.delete(b"k:0042".to_vec()).await.unwrap();
  oracle.remove(b"k:0042".as_slice());

  let range_start = b"k:0012".as_slice();
  let range_end = b"k:0088".as_slice();
  let expected_fwd: KvPairs = oracle
    .range(range_start.to_vec()..range_end.to_vec())
    .map(|(k, v)| (k.clone(), v.clone()))
    .collect();
  let mut expected_rev = expected_fwd.clone();
  expected_rev.reverse();

  for prefetch in [0_usize, 2, 4] {
    for hint in [CacheHint::Normal, CacheHint::LowBypass] {
      for limit in [0_usize, 1, 7, 25, usize::MAX] {
        let got_fwd = lsm
          .scan_with_opts(
            range_start,
            range_end,
            ScanOpts {
              reverse: false,
              limit,
              prefetch_blocks: prefetch,
              data_cache_hint: hint,
            },
          )
          .await
          .unwrap();
        assert_eq!(
          got_fwd,
          expected_fwd.iter().take(limit).cloned().collect::<Vec<_>>(),
          "fwd mismatch prefetch={prefetch} limit={limit}"
        );

        let got_rev = lsm
          .scan_with_opts(
            range_start,
            range_end,
            ScanOpts {
              reverse: true,
              limit,
              prefetch_blocks: prefetch,
              data_cache_hint: hint,
            },
          )
          .await
          .unwrap();
        assert_eq!(
          got_rev,
          expected_rev.iter().take(limit).cloned().collect::<Vec<_>>(),
          "rev mismatch prefetch={prefetch} limit={limit}"
        );
      }
    }
  }
}

#[hio::test]
async fn k07_streaming_scan_skips_unopened_ssts_and_caps_lookahead() {
  let obj = CountingObjStore::default();
  let mut cfg = LsmCfg::new(72, Epoch(1));
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  cfg.memtable_max_byte = 64 * 1024;

  let lsm: LsmEngine<CountingObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg, obj.clone(), MockHybridCache::default())
      .await
      .unwrap();

  let mut sst_keys = Vec::new();
  for shard_part in 1..=6_u32 {
    for i in 0..80_u32 {
      let k = format!("p{shard_part}:{i:04}");
      let v = format!("payload-{shard_part}-{i:04}-{}", "a".repeat(40));
      lsm.put(k.into_bytes(), v.into_bytes()).await.unwrap();
    }
    let meta = lsm.flush().await.unwrap().unwrap();
    sst_keys.push(meta.sst_obj_key(72));
  }

  // Forward scan with limit=5 should stop after SST #1 and never open SST #3..#6.
  obj.clear_reads();
  let fwd = lsm
    .scan_with_opts(
      b"p1:0000",
      b"p9:9999",
      ScanOpts {
        reverse: false,
        limit: 5,
        prefetch_blocks: 1,
        data_cache_hint: CacheHint::Normal,
      },
    )
    .await
    .unwrap();
  let fwd_keys: Vec<Vec<u8>> = fwd.into_iter().map(|(k, _)| k).collect();
  assert_eq!(
    fwd_keys,
    vec![
      b"p1:0000".to_vec(),
      b"p1:0001".to_vec(),
      b"p1:0002".to_vec(),
      b"p1:0003".to_vec(),
      b"p1:0004".to_vec(),
    ]
  );
  let fwd_reads = obj.reads();
  for later_sst in &sst_keys[2..] {
    assert!(
      fwd_reads.iter().all(|(k, _)| k != later_sst),
      "early-stop forward scan must not open {later_sst}, reads={fwd_reads:?}"
    );
  }

  // Reverse scan on cold engine with prefetch_blocks=0 must not open early SST #1..#4.
  let obj_rev = CountingObjStore::default();
  let mut cfg_rev = LsmCfg::new(73, Epoch(1));
  cfg_rev.block_size_byte = MIN_BLOCK_SIZE;
  let lsm_rev: LsmEngine<CountingObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg_rev, obj_rev.clone(), MockHybridCache::default())
      .await
      .unwrap();
  let mut rev_sst_keys = Vec::new();
  for shard_part in 1..=6_u32 {
    for i in 0..80_u32 {
      let k = format!("p{shard_part}:{i:04}");
      let v = format!("payload-{shard_part}-{i:04}-{}", "a".repeat(40));
      lsm_rev.put(k.into_bytes(), v.into_bytes()).await.unwrap();
    }
    let meta = lsm_rev.flush().await.unwrap().unwrap();
    rev_sst_keys.push(meta.sst_obj_key(73));
  }

  obj_rev.clear_reads();
  let rev = lsm_rev
    .scan_with_opts(
      b"p1:0000",
      b"p9:9999",
      ScanOpts {
        reverse: true,
        limit: 5,
        prefetch_blocks: 0,
        data_cache_hint: CacheHint::LowBypass,
      },
    )
    .await
    .unwrap();
  let rev_keys: Vec<Vec<u8>> = rev.into_iter().map(|(k, _)| k).collect();
  assert_eq!(
    rev_keys,
    vec![
      b"p6:0079".to_vec(),
      b"p6:0078".to_vec(),
      b"p6:0077".to_vec(),
      b"p6:0076".to_vec(),
      b"p6:0075".to_vec(),
    ]
  );
  let rev_reads = obj_rev.reads();
  for earlier_sst in &rev_sst_keys[..4] {
    assert!(
      rev_reads.iter().all(|(k, _)| k != earlier_sst),
      "early-stop reverse scan must not open {earlier_sst}, reads={rev_reads:?}"
    );
  }
}

#[hio::test]
async fn k07_low_bypass_scan_writes_zero_disk_cache_bytes() {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-lsm-k07-bypass-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  let driver = hio::try_current_driver().expect("active hio driver");
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 4 * io_align() as u64))
    .await
    .unwrap();

  let obj = CountingObjStore::default();
  let cache = HybridCache::new(512 * 1024, disk);
  let mut cfg = LsmCfg::new(74, Epoch(1));
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  cfg.memtable_max_byte = 512 * 1024;

  let lsm = LsmEngine::open(cfg, obj.clone(), cache).await.unwrap();
  for i in 0..300_u32 {
    let k = format!("row:{i:05}").into_bytes();
    let v = format!("payload-{i:05}-{}", "z".repeat(48)).into_bytes();
    lsm.put(k, v).await.unwrap();
  }
  lsm.flush().await.unwrap();

  // Warm SST metadata with one point lookup and drain its baseline cache stats.
  let _ = lsm.get(b"row:00000").await.unwrap();
  let before = lsm.cache_stats();

  let scanned = lsm
    .scan_with_opts(
      b"row:00010",
      b"row:00290",
      ScanOpts {
        reverse: false,
        limit: 280,
        prefetch_blocks: 2,
        data_cache_hint: CacheHint::LowBypass,
      },
    )
    .await
    .unwrap();
  assert_eq!(scanned.len(), 280);

  let after = lsm.cache_stats();
  assert!(
    after.bypass_cnt > before.bypass_cnt,
    "expected LowBypass data blocks to bypass cache admission: before={before:?} after={after:?}"
  );
  assert_eq!(after.write_queued, before.write_queued);
  assert_eq!(after.disk_write_bytes, before.disk_write_bytes);

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn os4_02_concurrent_cold_get_coalesces_64k_tail_read() {
  let obj = CountingObjStore::default();
  let mut cfg = LsmCfg::new(75, Epoch(1));
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  cfg.memtable_max_byte = 64 * 1024;

  let lsm: LsmEngine<CountingObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg, obj.clone(), MockHybridCache::default())
      .await
      .unwrap();

  for i in 0..150_u32 {
    let k = format!("row:{i:05}");
    let v = format!("value-{i:05}-padding-0123456789");
    lsm.put(k.into_bytes(), v.into_bytes()).await.unwrap();
  }
  let sst = lsm.flush().await.unwrap().unwrap();
  assert!(sst.size_byte <= 64 * 1024);

  obj.clear_reads();
  obj.yield_range_read.set(true);

  let mut tasks = Vec::with_capacity(16);
  for _ in 0..16 {
    let eng = lsm.clone();
    tasks.push(spawn_local(async move { eng.get(b"row:00042").await }));
  }
  for t in tasks {
    let got = t.await.unwrap().unwrap();
    assert_eq!(
      got.as_deref(),
      Some(b"value-00042-padding-0123456789".as_slice())
    );
  }

  let reads = obj.reads();
  let tail_reads = reads
    .iter()
    .filter(|(_, r)| r.off == 0 && u64::from(r.len) == sst.size_byte)
    .count();
  assert_eq!(
    tail_reads, 1,
    "16 concurrent cold gets must coalesce tail window into 1 range_read, reads={reads:?}"
  );
  assert_eq!(
    reads.len(),
    2,
    "expected 1 coalesced tail read + 1 coalesced data block read, got {reads:?}"
  );
}

#[hio::test]
async fn os4_04_tail_cache_put_error_propagates_without_swallowing() {
  struct FailPutCache {
    inner: MockHybridCache,
  }

  impl BlockCache for FailPutCache {
    type Block = <MockHybridCache as BlockCache>::Block;

    async fn get(&self, key: BlockKey) -> CacheResult<Option<Self::Block>> {
      self.inner.get(key).await
    }

    async fn get_or_load<L: BlockLoader>(
      &self,
      key: BlockKey,
      loader: &L,
      hint: CacheHint,
    ) -> CacheResult<Self::Block> {
      self.inner.get_or_load(key, loader, hint).await
    }

    fn put(
      &self,
      _key: BlockKey,
      _data: AlignedBuf,
      _hint: CacheHint,
    ) -> CacheResult<AdmitDecision> {
      Err(CacheErr::Internal(Box::from("simulated tail put error")))
    }

    fn put_slice(
      &self,
      _key: BlockKey,
      _data: &[u8],
      _hint: CacheHint,
    ) -> CacheResult<AdmitDecision> {
      Err(CacheErr::Internal(Box::from("simulated tail put error")))
    }

    fn invalidate(&self, key: BlockKey) -> CacheResult<bool> {
      self.inner.invalidate(key)
    }

    fn stat(&self) -> CacheStat {
      self.inner.stat()
    }
  }

  let obj = CountingObjStore::default();
  let mut cfg = LsmCfg::new(76, Epoch(1));
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  cfg.memtable_max_byte = 64 * 1024;

  let lsm: LsmEngine<CountingObjStore, PlatDriver, FailPutCache> = LsmEngine::open_with_cache(
    cfg,
    obj,
    FailPutCache {
      inner: MockHybridCache::default(),
    },
  )
  .await
  .unwrap();

  for i in 0..40_u32 {
    let k = format!("row:{i:05}");
    let v = format!("value-{i:05}-padding-0123456789");
    lsm.put(k.into_bytes(), v.into_bytes()).await.unwrap();
  }
  lsm.flush().await.unwrap().unwrap();

  let err = lsm
    .get(b"row:00010")
    .await
    .expect_err("tail section put error must propagate");
  assert!(
    matches!(err, LsmErr::Cache(ref msg) if msg.contains("simulated tail put error")),
    "unexpected err: {err:?}"
  );
}
