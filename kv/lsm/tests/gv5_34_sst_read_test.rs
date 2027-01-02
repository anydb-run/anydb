//! Regression tests for GV5_34: zero duplicate cache lookups on warm SST point reads
//! and error propagation from `cache.invalidate`.

use core::{
  cell::{Cell, RefCell},
  error::Error,
};
use std::rc::Rc;

use anydb_kv_format::WalOp;
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, LsmErr};
use anydb_mock_cache::{MockCacheCfg, MockHybridCache};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cache::{
  AdmitDecision, BlockCache, BlockKey, BlockKind, BlockLoader, CacheErr, CacheHint, CacheResult,
  CacheStat,
};
use anydb_spi_type::Epoch;
use hio::PlatDriver;
use hio_buf::AlignedBuf;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[derive(Clone)]
struct CountingCache {
  inner: Rc<MockHybridCache>,
  get_kinds: Rc<RefCell<Vec<BlockKind>>>,
  get_or_load_kinds: Rc<RefCell<Vec<BlockKind>>>,
  fail_invalidate: Rc<Cell<bool>>,
  fail_get_filter: Rc<Cell<bool>>,
}

impl CountingCache {
  fn new() -> Self {
    Self {
      inner: Rc::new(MockHybridCache::new(MockCacheCfg::default())),
      get_kinds: Rc::new(RefCell::new(Vec::new())),
      get_or_load_kinds: Rc::new(RefCell::new(Vec::new())),
      fail_invalidate: Rc::new(Cell::new(false)),
      fail_get_filter: Rc::new(Cell::new(false)),
    }
  }

  fn reset_counts(&self) {
    self.get_kinds.borrow_mut().clear();
    self.get_or_load_kinds.borrow_mut().clear();
  }

  fn count_get(&self, kind: BlockKind) -> usize {
    self
      .get_kinds
      .borrow()
      .iter()
      .filter(|&&k| k == kind)
      .count()
  }

  fn count_get_or_load(&self, kind: BlockKind) -> usize {
    self
      .get_or_load_kinds
      .borrow()
      .iter()
      .filter(|&&k| k == kind)
      .count()
  }
}

impl BlockCache for CountingCache {
  type Block = <MockHybridCache as BlockCache>::Block;

  async fn get(&self, key: BlockKey) -> CacheResult<Option<Self::Block>> {
    self.get_kinds.borrow_mut().push(key.kind);
    if key.kind == BlockKind::Filter && self.fail_get_filter.get() {
      return Err(CacheErr::CorruptChecksum);
    }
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
    self.inner.put_slice(key, data, hint)
  }

  fn invalidate(&self, key: BlockKey) -> CacheResult<bool> {
    if self.fail_invalidate.get() {
      return Err(CacheErr::InvalidKey);
    }
    self.inner.invalidate(key)
  }

  fn stat(&self) -> CacheStat {
    self.inner.stat()
  }
}

async fn seed_warm_engine(
  cache: &CountingCache,
) -> TestResult<LsmEngine<MemObjStore, PlatDriver, CountingCache>> {
  let obj = MemObjStore::new();
  let mut cfg = LsmCfg::new(91, Epoch(1));
  cfg.durability = DurabilityMode::SyncWal;
  let eng = LsmEngine::<_, PlatDriver, _>::open_with_cache(cfg, obj, cache.clone()).await?;
  eng
    .write_batch(
      vec![
        WalOp::put(b"k001".to_vec(), b"val1".to_vec()),
        WalOp::put(b"k999".to_vec(), b"val9".to_vec()),
      ],
      None,
    )
    .await?;
  let _ = eng.flush().await?;
  // Warm up footer, filter, index, and data block on a cold read.
  assert_eq!(eng.get(b"k001").await?, Some(b"val1".to_vec()));
  Ok(eng)
}

#[hio::test]
async fn gv5_34_warm_sst_point_read_performs_single_cache_lookup_per_block() -> TestResult {
  let cache = CountingCache::new();
  let eng = seed_warm_engine(&cache).await?;

  // 1. Warm positive hit: 1 Meta get_or_load, 1 Filter get, 1 Index get, 1 Data get_or_load.
  cache.reset_counts();
  assert_eq!(eng.get(b"k001").await?, Some(b"val1".to_vec()));
  assert_eq!(cache.count_get_or_load(BlockKind::Meta), 1);
  assert_eq!(cache.count_get(BlockKind::Filter), 1);
  assert_eq!(cache.count_get_or_load(BlockKind::Filter), 0);
  assert_eq!(cache.count_get(BlockKind::Index), 1);
  assert_eq!(cache.count_get_or_load(BlockKind::Index), 0);
  assert_eq!(cache.count_get_or_load(BlockKind::Data), 1);

  // 2. Warm negative bloom-filter hit (key within [k001, k999]): skips index lookup completely.
  cache.reset_counts();
  assert_eq!(eng.get(b"k500_missing").await?, None);
  assert_eq!(cache.count_get_or_load(BlockKind::Meta), 1);
  assert_eq!(cache.count_get(BlockKind::Filter), 1);
  assert_eq!(cache.count_get(BlockKind::Index), 0);
  assert_eq!(cache.count_get_or_load(BlockKind::Index), 0);
  assert_eq!(cache.count_get_or_load(BlockKind::Data), 0);
  Ok(())
}

#[hio::test]
async fn gv5_34_invalidate_error_in_try_get_cached_block_propagates() -> TestResult {
  let cache = CountingCache::new();
  let eng = seed_warm_engine(&cache).await?;

  cache.fail_get_filter.set(true);
  cache.fail_invalidate.set(true);
  let err = eng
    .get(b"k001")
    .await
    .expect_err("invalidate contract error must propagate");
  assert_eq!(err, LsmErr::Cache(CacheErr::InvalidKey.to_string().into()));
  Ok(())
}
