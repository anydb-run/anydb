//! Regression tests for SY1_34 CacheHint::LowBypass on large scans and O(1) WalSegCache retention.

use core::future::Future;
use std::{
  env,
  error::Error,
  fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_format::MIN_BLOCK_SIZE;
use anydb_kv_lsm::{DurabilityMode, LOW_BYPASS_SCAN_LIMIT, LsmCfg, LsmEngine, SharedWalSegCache};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;
use hio::PlatDriver;
use hio_cache::{HybridCfg, RegionCache, RegionCfg, WritePolicy};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[derive(Clone, Default)]
struct FetchCountingObj {
  inner: MemObjStore,
}

impl ObjStreamStore for FetchCountingObj {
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

impl ObjStore for FetchCountingObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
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

async fn open_small_mem_cache(
  tag: &str,
  mem_max_byte: usize,
  obj: FetchCountingObj,
) -> TestResult<(PathBuf, HybridCache<FetchCountingObj, PlatDriver>)> {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-sy1-34-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  let driver = hio::try_current_driver().ok_or("missing active hio driver")?;
  let disk: RegionCache<PlatDriver> =
    open_region_cache(driver, RegionCfg::new(&dir, 2, 16 * 1024)).await?;
  let mut hcfg = HybridCfg::new(mem_max_byte);
  hcfg.write_policy = WritePolicy::WriteOnEviction;
  let cache = HybridCache::with_cfg(
    hcfg,
    disk,
    obj,
    anydb_cache_hybrid::HybridAdmit::Always(hio_cache::AlwaysAdmit),
  );
  Ok((dir, cache))
}

#[hio::test]
async fn sy1_34_large_scan_uses_low_bypass_preserves_hot_blocks_and_meta_high() -> TestResult {
  assert_eq!(LOW_BYPASS_SCAN_LIMIT, 64);
  let obj = FetchCountingObj::default();
  // Small 48 KiB S3Fifo memory budget so > 160 KiB of cold scan blocks would evict hot blocks if not bypassed.
  let (dir, cache) = open_small_mem_cache("bypass", 48 * 1024, obj.clone()).await?;
  let mut cfg = LsmCfg::new(134, Epoch(1));
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  cfg.l0_compression = Some(anydb_kv_lsm::CompressionKind::Raw);
  cfg.memtable_max_byte = 4 * 1024 * 1024;
  let eng = LsmEngine::open(cfg, obj, cache).await?;

  // 1. Flush a hot SST and warm `hot:0001` in S3Fifo.
  for i in 0_u32..32 {
    let k = format!("hot:{i:04}").into_bytes();
    let v = format!("hv:{i:04}-payload").into_bytes();
    eng.put(k, v).await?;
  }
  let _ = eng.flush().await?.ok_or("expected hot SST")?;
  assert_eq!(
    eng.get(b"hot:0001").await?,
    Some(b"hv:0001-payload".to_vec())
  );
  let warm_stats = eng.cache_stats();
  assert!(warm_stats.obj_fetch >= 2);

  // 2. Flush multiple cold SSTs totaling > 200 KiB of raw SST data blocks.
  let cold_pad = vec![b'c'; 256];
  for batch in 0_u32..4 {
    for i in 0_u32..200 {
      let idx = batch * 200 + i;
      eng
        .put(format!("cold:{idx:05}").into_bytes(), cold_pad.clone())
        .await?;
    }
    let _ = eng.flush().await?.ok_or("expected cold SST")?;
  }

  // 3. Execute large range scan (`limit > 64`): data blocks use CacheHint::LowBypass.
  let before_scan = eng.cache_stats();
  let scanned = eng.scan(b"cold:", b"cold:~", false, usize::MAX).await?;
  assert_eq!(scanned.len(), 800);
  let after_scan = eng.cache_stats();
  assert!(
    after_scan.bypass_cnt > before_scan.bypass_cnt,
    "large scan must pass CacheHint::LowBypass: before={}, after={}",
    before_scan.bypass_cnt,
    after_scan.bypass_cnt
  );

  // 4. Hot point-lookup block must remain resident in S3Fifo with zero extra obj_fetch.
  let before_hot_recheck = eng.cache_stats();
  assert_eq!(
    eng.get(b"hot:0001").await?,
    Some(b"hv:0001-payload".to_vec())
  );
  let after_hot_recheck = eng.cache_stats();
  assert_eq!(after_hot_recheck.obj_fetch, before_hot_recheck.obj_fetch);
  assert!(after_hot_recheck.mem_hit > before_hot_recheck.mem_hit);

  // 5. Filter/Index/Meta blocks of cold SSTs used MetaHigh, so a point miss in `cold:` hits meta in memory.
  let before_miss = eng.cache_stats();
  assert_eq!(eng.get(b"cold:99999").await?, None);
  let after_miss = eng.cache_stats();
  assert_eq!(after_miss.obj_fetch, before_miss.obj_fetch);

  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[hio::test]
async fn sy1_34_shared_wal_seg_cache_retains_by_shard_and_bounds_bytes() -> TestResult {
  let obj = FetchCountingObj::default();
  let (dir1, cache1) = open_small_mem_cache("wal1", 128 * 1024, obj.clone()).await?;
  let (dir2, cache2) = open_small_mem_cache("wal2", 128 * 1024, obj.clone()).await?;

  // Budget = 32 KiB shared across 2 engines.
  let shared = SharedWalSegCache::new(32 * 1024);
  let mut cfg1 = LsmCfg::new(201, Epoch(1));
  cfg1.durability = DurabilityMode::SyncWal;
  cfg1.wal_seg_cache = Some(shared.clone());
  let mut cfg2 = LsmCfg::new(202, Epoch(1));
  cfg2.durability = DurabilityMode::SyncWal;
  cfg2.wal_seg_cache = Some(shared.clone());

  let e1 = LsmEngine::open(cfg1, obj.clone(), cache1).await?;
  let e2 = LsmEngine::open(cfg2, obj, cache2).await?;

  for seq in 1_u64..=10 {
    e1.put(format!("k1:{seq}").into_bytes(), vec![1; 512])
      .await?;
    e2.put(format!("k2:{seq}").into_bytes(), vec![2; 512])
      .await?;
  }

  let m1 = e1.list_wal_window_meta().await?;
  let m2 = e2.list_wal_window_meta().await?;
  for (first_seq, key) in &m1.sealed_seg_li {
    let seg_a = e1
      .read_wal_segment(*first_seq, key)
      .await?
      .ok_or("missing e1 wal seg")?;
    let seg_b = e1
      .read_wal_segment(*first_seq, key)
      .await?
      .ok_or("missing cached e1 wal seg")?;
    assert!(Rc::ptr_eq(&seg_a, &seg_b));
  }
  for (first_seq, key) in &m2.sealed_seg_li {
    let _ = e2
      .read_wal_segment(*first_seq, key)
      .await?
      .ok_or("missing e2 wal seg")?;
  }

  let st_before = shared.stats();
  assert!(st_before.used_bytes <= 32 * 1024);
  assert_eq!(st_before.cached_segs, 20);

  // Advancing low watermark on shard 201 evicts shard 201 entries < 6 while keeping shard 202 intact.
  let _ = e1.advance_low_watermark(6).await?;
  let st_after = shared.stats();
  assert_eq!(st_after.cached_segs, 15);

  // Closing e2 evicts shard 202 entries, leaving only shard 201's 5 entries.
  e2.close().await?;
  assert_eq!(shared.stats().cached_segs, 5);

  let _ = fs::remove_dir_all(&dir1);
  let _ = fs::remove_dir_all(&dir2);
  Ok(())
}
