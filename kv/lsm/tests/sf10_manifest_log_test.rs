use core::{cell::RefCell, future::Future};
use std::{
  collections::BTreeSet,
  env, fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_format::{EntryKind, FilterKeyDomain, Manifest, SstBuilder, SstMeta, encode_manifest};
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListCursor, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, ReadPage, ReadPageReq, StreamGetReq, StreamPutInit,
  UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::buf::io_align;
use hio_cache::RegionCfg;

type ManifestPuts = Rc<RefCell<Vec<(String, usize)>>>;

#[derive(Clone, Default)]
struct TrackingObj {
  inner: MemObjStore,
  manifest_puts: ManifestPuts,
}

impl TrackingObj {
  fn clear_manifest_puts(&self) {
    self.manifest_puts.borrow_mut().clear();
  }

  fn manifest_puts(&self) -> Vec<(String, usize)> {
    self.manifest_puts.borrow().clone()
  }
}

impl ObjStreamStore for TrackingObj {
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

impl ObjStore for TrackingObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().contains("/manifest") {
      self
        .manifest_puts
        .borrow_mut()
        .push((key.as_str().to_owned(), data.len()));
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

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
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
}

fn temp_dir(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  env::temp_dir().join(format!("anydb_sf10_{tag}_{}_{}", process::id(), nanos))
}

#[hio::test]
async fn sf10_10k_sst_flush_uses_tiny_version_edit_and_replays_checkpoint_plus_edits() {
  let obj = TrackingObj::default();
  let dir1 = temp_dir("10k_a");
  let dir2 = temp_dir("10k_b");
  let _ = fs::remove_dir_all(&dir1);
  let _ = fs::remove_dir_all(&dir2);
  let _ = fs::create_dir_all(&dir1);
  let _ = fs::create_dir_all(&dir2);

  let shard_id = 88_u64;
  // Build one backing SST belonging to shard 17 and reference it via K08 `backing = Some((17, 7))`.
  let mut b = SstBuilder::default().with_level(1).unwrap();
  b.push(b"backing:k1", EntryKind::Put, b"virtual-val")
    .unwrap();
  let built = b.finish().unwrap();
  let backing_key = ObjKey::parse("shard/17/sst/00000000000000000007").unwrap();
  obj
    .put(&backing_key, &built.bytes, PutCond::if_absent())
    .await
    .unwrap();
  let mut virtual_meta = SstMeta::new(
    1,
    1,
    (built.min_key, built.max_key),
    built.bytes.len() as u64,
    built.entry_cnt,
    FilterKeyDomain::FullKey,
  );
  virtual_meta.backing = Some((17, 7));

  let mut sst_li = Vec::with_capacity(10_000);
  sst_li.push(virtual_meta);
  for id in 2..=10_000_u64 {
    sst_li.push(SstMeta::new(
      id,
      1,
      (
        format!("z:{id:08}").into_bytes(),
        format!("z:{id:08}").into_bytes(),
      ),
      4096,
      16,
      FilterKeyDomain::FullKey,
    ));
  }
  let full_ckpt_bytes = encode_manifest(&Manifest {
    shard_id,
    epoch: 1,
    edit_seq: 0,
    next_sst_id: 10_001,
    wal_flushed_seq: 0,
    low_watermark_seq: 0,
    sst_li,
    checkpoints: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  })
  .unwrap();
  obj
    .put(
      &ObjKey::parse("shard/88/manifest").unwrap(),
      &full_ckpt_bytes,
      PutCond::fence("shard:88", Epoch(1)),
    )
    .await
    .unwrap();

  let driver = hio::try_current_driver().expect("active hio driver");
  let disk1 = open_region_cache(
    Rc::clone(&driver),
    RegionCfg::new(&dir1, 2, 8 * io_align() as u64),
  )
  .await
  .unwrap();
  let mut cfg = LsmCfg::new(shard_id, Epoch(1));
  cfg.durability = DurabilityMode::AsyncBatch;
  cfg.manifest_checkpoint_interval = 8;
  let cache1 = HybridCache::new(512 * 1024, disk1);
  let e1 = LsmEngine::open(cfg, obj.clone(), cache1).await.unwrap();

  // Virtual SST backing read resolves cleanly without `obj_key: String`.
  assert_eq!(
    e1.get(b"backing:k1").await.unwrap(),
    Some(b"virtual-val".to_vec())
  );

  // Single flush on 10,000-SST manifest writes <= 512 B incremental VersionEdit (>1000x savings).
  obj.clear_manifest_puts();
  e1.put(b"hot:0000".to_vec(), b"v0".to_vec()).await.unwrap();
  let flushed = e1.flush().await.unwrap().unwrap();
  assert_eq!(flushed.sst_id, 10_001);
  let puts = obj.manifest_puts();
  assert_eq!(puts.len(), 2);
  assert!(puts[0].0.ends_with("/manifest.edit/00000000000000000001"));
  assert!(puts[1].0.ends_with("/manifest.edit/00000000000000000002"));
  for (key, size) in &puts {
    assert!(
      *size <= 512,
      "expected incremental VersionEdit <= 512 B with 10k SSTs for {key}, got {size}",
    );
    assert!(full_ckpt_bytes.len() / *size >= 1_000);
  }

  // Run enough edits to trigger at least one periodic checkpoint plus trailing edits after it.
  for step in 1..=10_u32 {
    e1.put(
      format!("hot:{step:04}").into_bytes(),
      format!("val:{step}").into_bytes(),
    )
    .await
    .unwrap();
    let _ = e1.flush().await.unwrap().unwrap();
  }
  e1.advance_low_watermark(5).await.unwrap();

  let snap_online = e1.manifest_snapshot();
  let online_ids: BTreeSet<u64> = snap_online.sst_li.iter().map(|m| m.sst_id).collect();
  assert_eq!(online_ids.len(), 10_011);

  // Reopen cold engine and verify exact state reconstruction from Checkpoint + trailing VersionEdits.
  let disk2 = open_region_cache(driver, RegionCfg::new(&dir2, 2, 8 * io_align() as u64))
    .await
    .unwrap();
  let mut cfg2 = LsmCfg::new(shard_id, Epoch(2));
  cfg2.manifest_checkpoint_interval = 8;
  let cache2 = HybridCache::new(512 * 1024, disk2);
  let e2 = LsmEngine::open(cfg2, obj, cache2).await.unwrap();

  let snap_reopen = e2.manifest_snapshot();
  let reopen_ids: BTreeSet<u64> = snap_reopen.sst_li.iter().map(|m| m.sst_id).collect();
  assert_eq!(reopen_ids, online_ids);
  assert_eq!(snap_reopen.edit_seq, snap_online.edit_seq + 1);
  assert_eq!(snap_reopen.epoch, 2);
  assert_eq!(snap_reopen.wal_flushed_seq, snap_online.wal_flushed_seq);
  assert_eq!(snap_reopen.low_watermark_seq, 5);
  assert_eq!(
    e2.get(b"backing:k1").await.unwrap(),
    Some(b"virtual-val".to_vec())
  );
  assert_eq!(e2.get(b"hot:0010").await.unwrap(), Some(b"val:10".to_vec()));

  let _ = fs::remove_dir_all(dir1);
  let _ = fs::remove_dir_all(dir2);
}
