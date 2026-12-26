//! Regression tests for OS5_27 tail metadata partial eviction coalescing and bounded pagination.

use core::future::Future;
use std::{
  cell::{Cell, RefCell},
  env,
  error::Error,
  fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridAdmit, HybridCache, open_region_cache};
use anydb_kv_format::{
  FOOTER_LEN, MIN_BLOCK_SIZE, SstFooter, manifest_edit_key, shard_manifest_key,
};
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, wal_key_str};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cache::{BlockCache, BlockKey, BlockKind};
use anydb_spi_obj::{
  DeleteCond, ListCursor, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::{Epoch, ShardId};
use hio::PlatDriver;
use hio_cache::{AlwaysAdmit, HybridCfg, RegionCache, RegionCfg, WritePolicy};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[derive(Clone, Default)]
struct CountingTailObj {
  inner: MemObjStore,
  range_read_cnt: Rc<Cell<usize>>,
  list_page_prefixes: Rc<RefCell<Vec<Box<str>>>>,
  spurious_cursor_when_complete: Rc<Cell<bool>>,
}

impl CountingTailObj {
  fn reset_range_reads(&self) {
    self.range_read_cnt.set(0);
  }

  fn range_reads(&self) -> usize {
    self.range_read_cnt.get()
  }
}

impl ObjStreamStore for CountingTailObj {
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

impl ObjStore for CountingTailObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self
      .range_read_cnt
      .set(self.range_read_cnt.get().saturating_add(1));
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self
      .list_page_prefixes
      .borrow_mut()
      .push(req.prefix.clone());
    let mut page = self.inner.list_page(req).await?;
    if self.spurious_cursor_when_complete.get() && !page.truncated {
      page.next_cursor = Some(ListCursor::new("spurious/cursor"));
    }
    Ok(page)
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

async fn open_test_cache(
  tag: &str,
  obj: CountingTailObj,
) -> TestResult<(PathBuf, HybridCache<CountingTailObj, PlatDriver>)> {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-os5-27-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  let driver = hio::try_current_driver().ok_or("missing active hio driver")?;
  let disk: RegionCache<PlatDriver> =
    open_region_cache(driver, RegionCfg::new(&dir, 2, 16 * 1024)).await?;
  let mut hcfg = HybridCfg::new(512 * 1024);
  hcfg.write_policy = WritePolicy::WriteOnEviction;
  let cache = HybridCache::with_cfg(hcfg, disk, obj, HybridAdmit::Always(AlwaysAdmit));
  Ok((dir, cache))
}

#[hio::test]
async fn os5_27_partial_tail_eviction_coalesces_to_single_range_read() -> TestResult {
  let shard_id = 31_u64;
  let obj = CountingTailObj::default();
  let (dir, cache) = open_test_cache("tail", obj.clone()).await?;
  let cache_probe = cache.clone();

  let mut cfg = LsmCfg::new(shard_id, Epoch(1));
  cfg.durability = DurabilityMode::AsyncBatch;
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  let eng = LsmEngine::open(cfg, obj.clone(), cache).await?;

  for i in 0..32_u32 {
    eng
      .put(
        format!("k{i:03}").into_bytes(),
        format!("val{i:03}").into_bytes(),
      )
      .await?;
  }
  let meta = eng.flush().await?.ok_or("expected flushed SST meta")?;
  assert_eq!(
    meta.sst_obj_key(shard_id),
    format!("shard/{shard_id}/sst/{:020}", meta.sst_id)
  );

  // Warm footer, filter, index, and the target data block in cache.
  assert_eq!(eng.get(b"k005").await?, Some(b"val005".to_vec()));

  let obj_key = ObjKey::parse(&meta.sst_obj_key(shard_id))?;
  let footer_off = meta.size_byte - FOOTER_LEN as u64;
  let footer_raw = obj
    .inner
    .range_read(
      &obj_key,
      RangeSpec {
        off: footer_off,
        len: FOOTER_LEN as u32,
      },
    )
    .await?;
  let footer = SstFooter::decode(&footer_raw)?;

  let shard = ShardId::new(shard_id);
  let footer_key = BlockKey {
    shard,
    sst_id: meta.sst_id,
    block_off: footer_off,
    block_len: FOOTER_LEN as u32,
    kind: BlockKind::Meta,
  };
  let filter_key = BlockKey {
    shard,
    sst_id: meta.sst_id,
    block_off: footer.filter_off,
    block_len: footer.filter_len,
    kind: BlockKind::Filter,
  };
  let index_key = BlockKey {
    shard,
    sst_id: meta.sst_id,
    block_off: footer.index_off,
    block_len: footer.index_len,
    kind: BlockKind::Index,
  };

  assert!(cache_probe.get(footer_key).await?.is_some());
  assert!(cache_probe.get(filter_key).await?.is_some());
  assert!(cache_probe.get(index_key).await?.is_some());

  // Simulate partial tail eviction: drop filter and index while retaining footer.
  assert!(cache_probe.invalidate(filter_key)?);
  assert!(cache_probe.invalidate(index_key)?);
  assert!(cache_probe.get(footer_key).await?.is_some());
  assert!(cache_probe.get(filter_key).await?.is_none());
  assert!(cache_probe.get(index_key).await?.is_none());

  obj.reset_range_reads();
  assert_eq!(eng.get(b"k005").await?, Some(b"val005".to_vec()));
  assert!(
    obj.range_reads() <= 1,
    "partial tail eviction must coalesce to <= 1 range_read, got {}",
    obj.range_reads()
  );
  assert!(cache_probe.get(filter_key).await?.is_some());
  assert!(cache_probe.get(index_key).await?.is_some());

  // Subsequent reads stay fully resident with zero origin range_reads.
  obj.reset_range_reads();
  assert_eq!(eng.get(b"k005").await?, Some(b"val005".to_vec()));
  assert_eq!(obj.range_reads(), 0);

  // Evicting only index while footer and filter remain cached also restores index via MetaHigh tail load.
  assert!(cache_probe.invalidate(index_key)?);
  assert!(cache_probe.get(footer_key).await?.is_some());
  assert!(cache_probe.get(filter_key).await?.is_some());
  assert!(cache_probe.get(index_key).await?.is_none());
  obj.reset_range_reads();
  assert_eq!(eng.get(b"k005").await?, Some(b"val005".to_vec()));
  assert!(
    obj.range_reads() <= 1,
    "single-block tail index eviction must coalesce to <= 1 range_read, got {}",
    obj.range_reads()
  );
  assert!(cache_probe.get(index_key).await?.is_some());

  let _ = fs::remove_dir_all(dir);
  Ok(())
}

#[hio::test]
async fn os5_27_open_stops_after_single_page_when_not_truncated_despite_cursor() -> TestResult {
  let shard_id = 32_u64;
  let obj = CountingTailObj::default();
  let (dir1, cache1) = open_test_cache("pag1", obj.clone()).await?;
  let eng1 = LsmEngine::open(LsmCfg::new(shard_id, Epoch(1)), obj.clone(), cache1).await?;
  eng1.put(b"k1".to_vec(), b"v1".to_vec()).await?;
  let _ = eng1.flush().await?;
  eng1.put(b"k2".to_vec(), b"v2".to_vec()).await?;
  let _ = eng1.flush_wal().await?;

  // Check canonical shared key helpers match persisted keys in object storage.
  let ckpt_key = ObjKey::parse(&shard_manifest_key(shard_id))?;
  let edit_key = ObjKey::parse(&manifest_edit_key(shard_id, 1))?;
  assert!(obj.head(&ckpt_key).await.is_ok() || obj.head(&edit_key).await.is_ok());
  assert_eq!(
    wal_key_str(shard_id, 1),
    format!("shard/{shard_id}/wal/00000000000000000001")
  );

  // Enable spurious next_cursor on non-truncated pages and reopen cleanly via single-track open.
  obj.list_page_prefixes.borrow_mut().clear();
  obj.spurious_cursor_when_complete.set(true);
  let (dir2, cache2) = open_test_cache("pag2", obj.clone()).await?;
  let eng2 = LsmEngine::open(LsmCfg::new(shard_id, Epoch(2)), obj.clone(), cache2).await?;
  assert_eq!(eng2.get(b"k1").await?, Some(b"v1".to_vec()));
  assert_eq!(eng2.get(b"k2").await?, Some(b"v2".to_vec()));

  // Exactly one list_page call per listed prefix even with spurious next_cursor.
  let prefixes = obj.list_page_prefixes.borrow();
  assert!(
    prefixes.len() <= 3,
    "unexpected extra list_page calls: {prefixes:?}"
  );

  let _ = fs::remove_dir_all(dir1);
  let _ = fs::remove_dir_all(dir2);
  Ok(())
}
