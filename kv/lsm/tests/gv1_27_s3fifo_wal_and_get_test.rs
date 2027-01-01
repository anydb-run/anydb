//! Regression tests for GV1_27 S3-FIFO WAL segment cache, zero-clone LsmEngine::get, and ExpBackoff retry.

use core::{cell::Cell, error::Error, future::Future};
use std::{
  io::{Error as IoError, ErrorKind},
  rc::Rc,
};

use anydb_kv_format::WalOp;
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, RetryCfg, RetryingObj, SharedWalSegCache};
use anydb_mock_cache::{MockCacheCfg, MockHybridCache};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, PutMatch, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::PlatDriver;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const LA5_08_SEG_BYTE: usize = 64;

fn assert_la5_08_index_matches_resident(cache: &SharedWalSegCache) {
  let stats = cache.stats();
  assert_eq!(stats.indexed_segs, stats.cached_segs);
  assert!(cache.__index_matches_resident());
}

fn assert_la5_08_full_rotation(shard_cnt: usize) {
  let cache = SharedWalSegCache::new(shard_cnt * LA5_08_SEG_BYTE);
  for shard_id in 0..shard_cnt as u64 {
    cache.__insert_seg(shard_id, 1, 1, LA5_08_SEG_BYTE);
  }
  assert_eq!(cache.stats().cached_segs, shard_cnt);
  assert_eq!(cache.stats().indexed_segs, shard_cnt);
  assert_eq!(cache.stats().evict_cnt, 0);
  assert_la5_08_index_matches_resident(&cache);

  for round in 0..2_u64 {
    for shard_id in 0..shard_cnt as u64 {
      let first_seq = round + 2;
      let evict_before = cache.stats().evict_cnt;
      let del_before = cache.stats().index_del_cnt;
      cache.__insert_seg(shard_id, first_seq, first_seq, LA5_08_SEG_BYTE);
      let stats = cache.stats();
      assert_eq!(stats.evict_cnt, evict_before + 1);
      assert_eq!(stats.index_del_cnt, del_before + 1);
      assert_eq!(stats.indexed_segs, shard_cnt);
      assert_eq!(stats.cached_segs, shard_cnt);
      assert!(cache.__contains(shard_id, first_seq));
      assert!(cache.__is_indexed(shard_id, first_seq));
      if shard_cnt <= 64 {
        assert_la5_08_index_matches_resident(&cache);
      }
    }
    assert_la5_08_index_matches_resident(&cache);
  }
}

#[test]
fn la5_08_rotates_64_and_4096_shards_with_single_index_removal() {
  assert_la5_08_full_rotation(64);
  assert_la5_08_full_rotation(4096);
}

#[test]
fn la5_08_multi_evict_overwrite_oversize_and_reclaim_keep_index_exact() {
  let cache = SharedWalSegCache::new(4 * LA5_08_SEG_BYTE);
  for shard_id in 0..4_u64 {
    cache.__insert_seg(shard_id, 1, 1, LA5_08_SEG_BYTE);
  }
  cache.__insert_seg(4, 1, 1, 3 * LA5_08_SEG_BYTE);
  assert_eq!(cache.stats().evict_cnt, 3);
  assert_eq!(cache.stats().index_del_cnt, 3);
  assert_la5_08_index_matches_resident(&cache);

  let cache = SharedWalSegCache::new(3 * LA5_08_SEG_BYTE);
  for shard_id in 0..3_u64 {
    cache.__insert_seg(shard_id, 1, 1, LA5_08_SEG_BYTE);
  }
  cache.__insert_seg(0, 1, 1, LA5_08_SEG_BYTE);
  assert_eq!(cache.stats().evict_cnt, 0);
  assert_eq!(cache.stats().index_del_cnt, 0);
  assert_la5_08_index_matches_resident(&cache);

  cache.__insert_seg(0, 1, 1, 2 * LA5_08_SEG_BYTE);
  assert_eq!(cache.stats().evict_cnt, 1);
  assert_eq!(cache.stats().index_del_cnt, 1);
  assert!(cache.__contains(0, 1));
  assert_la5_08_index_matches_resident(&cache);

  let before_oversize = cache.stats();
  cache.__insert_seg(0, 1, 1, 4 * LA5_08_SEG_BYTE);
  assert_eq!(cache.stats().evict_cnt, before_oversize.evict_cnt);
  assert_eq!(
    cache.stats().index_del_cnt,
    before_oversize.index_del_cnt + 1
  );
  assert!(!cache.__contains(0, 1));
  assert_la5_08_index_matches_resident(&cache);

  let cache = SharedWalSegCache::new(6 * LA5_08_SEG_BYTE);
  cache.__insert_seg(0, 1, 1, LA5_08_SEG_BYTE);
  cache.__insert_seg(0, 2, 2, LA5_08_SEG_BYTE);
  cache.__insert_seg(1, 1, 1, LA5_08_SEG_BYTE);
  cache.__insert_seg(2, 1, 1, LA5_08_SEG_BYTE);
  cache.__retain_since(0, 2);
  assert!(!cache.__contains(0, 1));
  assert!(cache.__contains(0, 2));
  assert_la5_08_index_matches_resident(&cache);

  cache.__remove(1, 1);
  assert_la5_08_index_matches_resident(&cache);
  cache.__evict_shard(2);
  assert!(!cache.__contains(2, 1));
  assert_la5_08_index_matches_resident(&cache);
}

#[derive(Clone)]
struct FlakyOnceObj {
  inner: MemObjStore,
  fail_puts: Rc<Cell<usize>>,
}

impl ObjStreamStore for FlakyOnceObj {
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

impl ObjStore for FlakyOnceObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let rem = self.fail_puts.get();
    if rem > 0 {
      self.fail_puts.set(rem - 1);
      return Err(ObjErr::Io(Box::new(IoError::new(
        ErrorKind::TimedOut,
        "transient put timeout",
      ))));
    }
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

#[hio::test]
async fn gv1_27_s3fifo_wal_evicts_under_budget_and_get_reads_without_cloning_meta() -> TestResult {
  let obj = MemObjStore::new();
  // Small 3 KiB cache so inserting 12 segments (~600B each) triggers bounded S3-FIFO eviction.
  let shared = SharedWalSegCache::new(3 * 1024);
  let mut cfg = LsmCfg::new(71, Epoch(1));
  cfg.durability = DurabilityMode::SyncWal;
  cfg.wal_seg_cache = Some(shared.clone());

  let eng = LsmEngine::<_, PlatDriver, _>::open_with_cache(
    cfg,
    obj,
    MockHybridCache::new(MockCacheCfg::default()),
  )
  .await?;

  for seq in 1_u64..=12 {
    let actual_seq = eng
      .write_batch(
        vec![WalOp::put(
          format!("k:{seq:02}").into_bytes(),
          vec![u8::try_from(seq)?; 512],
        )],
        None,
      )
      .await?;
    assert_eq!(actual_seq, seq);
    if seq == 6 {
      let _ = eng.flush().await?;
    }
  }

  let win = eng.list_wal_window_meta().await?;
  assert_eq!(win.sealed_seg_li.len(), 12);
  for (first_seq, key) in win.sealed_seg_li.iter() {
    let _ = eng
      .read_wal_segment(*first_seq, key)
      .await?
      .ok_or("missing sealed wal segment")?;
  }
  let stats = shared.stats();
  assert!(stats.used_bytes <= 3 * 1024);
  assert!(stats.evict_cnt > 0);
  assert!(stats.cached_segs < 12);
  assert_eq!(stats.indexed_segs, stats.cached_segs);
  assert_eq!(stats.index_del_cnt, stats.evict_cnt);

  // Verify point reads across flushed SST (`k:03`) and active MemTable (`k:11`) after `get` refactor.
  assert_eq!(eng.get(b"k:03").await?, Some(vec![3; 512]));
  assert_eq!(eng.get(b"k:11").await?, Some(vec![11; 512]));
  assert_eq!(eng.get(b"k:99").await?, None);

  // Advance low watermark and close to confirm tracked shard seq pruning removes remaining entries.
  let _ = eng.advance_low_watermark(10).await?;
  let wm_stats = shared.stats();
  assert_eq!(wm_stats.indexed_segs, wm_stats.cached_segs);
  assert!(wm_stats.index_del_cnt >= wm_stats.evict_cnt);
  eng.close().await?;
  let closed_stats = shared.stats();
  assert_eq!(closed_stats.cached_segs, 0);
  assert_eq!(closed_stats.indexed_segs, 0);
  Ok(())
}

#[hio::test]
async fn la5_08_wal_cache_index_tracks_multi_eviction_and_watermark() -> TestResult {
  let obj = MemObjStore::new();
  let shared = SharedWalSegCache::new(8 * 1024);
  let mut cfg = LsmCfg::new(72, Epoch(1));
  cfg.durability = DurabilityMode::SyncWal;
  cfg.wal_seg_cache = Some(shared.clone());

  let eng = LsmEngine::<_, PlatDriver, _>::open_with_cache(
    cfg,
    obj,
    MockHybridCache::new(MockCacheCfg::default()),
  )
  .await?;

  for seq in 1_u64..=8 {
    let actual_seq = eng
      .write_batch(
        vec![WalOp::put(
          format!("small:{seq:02}").into_bytes(),
          vec![u8::try_from(seq)?; 512],
        )],
        None,
      )
      .await?;
    assert_eq!(actual_seq, seq);
  }
  let mut big_val = vec![0_u8; 6000];
  let mut state = 0x1234_5678_9ABC_DEF0_u64;
  for byte in &mut big_val {
    state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
    *byte = (state >> 32) as u8;
  }
  let actual_seq = eng
    .write_batch(vec![WalOp::put(b"big:09".to_vec(), big_val)], None)
    .await?;
  assert_eq!(actual_seq, 9);

  let win = eng.list_wal_window_meta().await?;
  assert_eq!(win.sealed_seg_li.len(), 9);
  for (first_seq, key) in &win.sealed_seg_li[..8] {
    let _ = eng
      .read_wal_segment(*first_seq, key)
      .await?
      .ok_or("missing small wal segment")?;
  }
  let before_big = shared.stats();
  assert_eq!(before_big.evict_cnt, 0);
  assert_eq!(before_big.indexed_segs, before_big.cached_segs);

  let (big_first_seq, big_key) = &win.sealed_seg_li[8];
  let _ = eng
    .read_wal_segment(*big_first_seq, big_key)
    .await?
    .ok_or("missing big wal segment")?;
  let after_big = shared.stats();
  assert!(after_big.evict_cnt.saturating_sub(before_big.evict_cnt) >= 2);
  assert_eq!(
    after_big
      .index_del_cnt
      .saturating_sub(before_big.index_del_cnt),
    after_big.evict_cnt.saturating_sub(before_big.evict_cnt)
  );
  assert_eq!(after_big.indexed_segs, after_big.cached_segs);

  let _ = eng.advance_low_watermark(9).await?;
  let after_wm = shared.stats();
  assert_eq!(after_wm.cached_segs, 1);
  assert_eq!(after_wm.indexed_segs, 1);
  assert_eq!(after_wm.evict_cnt, after_big.evict_cnt);
  eng.close().await?;
  let closed = shared.stats();
  assert_eq!(closed.cached_segs, 0);
  assert_eq!(closed.indexed_segs, 0);
  Ok(())
}

#[hio::test]
async fn gv1_27_retrying_obj_uses_exp_backoff_and_rejects_deterministic_err() -> TestResult {
  let inner = FlakyOnceObj {
    inner: MemObjStore::new(),
    fail_puts: Rc::new(Cell::new(2)),
  };
  let retrying = RetryingObj::with_cfg(
    inner.clone(),
    RetryCfg {
      max_attempts: 4,
      base_backoff_ms: 1,
      max_backoff_ms: 4,
    },
  );
  let key = ObjKey::parse("gv1_27/retry_key")?;
  let meta = retrying
    .put(
      &key,
      b"payload",
      PutCond::default().with_match(PutMatch::IfAbsent),
    )
    .await?;
  assert_eq!(meta.size_byte, 7);
  assert_eq!(inner.fail_puts.get(), 0);

  let err = retrying
    .put(
      &key,
      b"other",
      PutCond::default().with_match(PutMatch::IfAbsent),
    )
    .await
    .expect_err("deterministic AlreadyExists must not succeed");
  assert!(matches!(err, ObjErr::AlreadyExists));
  Ok(())
}
