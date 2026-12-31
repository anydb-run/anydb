//! A short manifest listing must not roll a fully truncated shard back to sequence zero.

use core::{cell::Cell, error::Error};
use std::rc::Rc;

use anydb_kv_format::{
  FormatErr, decode_version_edit, manifest_edit_key, manifest_edit_prefix, shard_manifest_key,
  wal_prefix,
};
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, LsmErr};
use anydb_mock_cache::MockHybridCache;
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  PutCond, RangeSpec, ReadPage, ReadPageReq,
};
use anydb_spi_type::Epoch;
use hio::PlatDriver;

type Engine<O> = LsmEngine<O, PlatDriver, MockHybridCache>;
type TestResult<T = ()> = Result<T, Box<dyn Error>>;
const SHARD: u64 = 37;

// Only the edit listing is stale. All direct reads, fencing and writes remain authoritative.
struct ShortManifest {
  inner: MemObjStore,
  injected: Rc<Cell<bool>>,
}

impl ObjStore for ShortManifest {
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
    let mut page = self.inner.list_page(req).await?;
    if req.prefix.as_ref() == manifest_edit_prefix(SHARD) {
      let first = manifest_edit_key(SHARD, 1);
      let count = page.item_li.len();
      page.item_li.retain(|item| item.key.as_str() == first);
      if page.item_li.len() != count {
        self.injected.set(true);
      }
      page.next_cursor = None;
      page.truncated = false;
    }
    Ok(page)
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    self.inner.read_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

async fn write_and_truncate() -> TestResult<MemObjStore> {
  let store = MemObjStore::new();
  let mut cfg = LsmCfg::new(SHARD, Epoch(1));
  cfg.durability = DurabilityMode::SyncWal;
  let writer = Engine::open_with_cache(cfg, store.clone(), MockHybridCache::default()).await?;
  assert_eq!(writer.put(b"a".to_vec(), b"x".to_vec()).await?, 1);
  assert_eq!(writer.put(b"b".to_vec(), b"y".to_vec()).await?, 2);
  assert_eq!(writer.durable_wal_seq(), 2);
  assert!(writer.flush().await?.is_some());
  assert_eq!(writer.truncate_wal_before(3).await?, 2);
  assert_eq!(writer.manifest_snapshot().edit_seq, 3);
  Ok(store)
}

async fn assert_recovered(engine: &Engine<impl ObjStore>) -> TestResult {
  assert_eq!(engine.durable_wal_seq(), 2);
  assert_eq!(engine.next_seq(), 3);
  assert_eq!(engine.manifest_snapshot().low_watermark_seq, 3);
  assert_eq!(engine.get(b"a").await?, Some(b"x".to_vec()));
  assert_eq!(engine.get(b"b").await?, Some(b"y".to_vec()));
  Ok(())
}

async fn check_short_listing(store: MemObjStore, mut cfg: LsmCfg) -> TestResult {
  let checkpoint = ObjKey::parse(&shard_manifest_key(SHARD))?;
  assert!(matches!(
    store.head(&checkpoint).await,
    Err(ObjErr::NotFound)
  ));
  for seq in 1..=3 {
    let key = ObjKey::parse(&manifest_edit_key(SHARD, seq))?;
    let edit = decode_version_edit(&store.get(&key).await?.data)?;
    assert_eq!(edit.edit_seq, seq);
    assert_eq!(edit.epoch, 1);
    assert_eq!(edit.wal_flushed_seq, if seq == 1 { 0 } else { 2 });
    if seq == 2 {
      assert_eq!(edit.add_sst_li.len(), 1);
    }
    if seq == 3 {
      assert_eq!(edit.low_watermark_seq, 3);
    }
  }
  assert!(store.prefix_empty(&wal_prefix(SHARD), None).await?);

  let injected = Rc::new(Cell::new(false));
  let short = ShortManifest {
    inner: store.clone(),
    injected: injected.clone(),
  };
  cfg.durability = DurabilityMode::SyncWal;
  let result = Engine::open_with_cache(cfg, short, MockHybridCache::default()).await;
  assert!(injected.get());
  match result {
    Ok(reader) => assert_recovered(&reader).await?,
    Err(LsmErr::Format(FormatErr::InvalidBlock(_)) | LsmErr::ManifestConflict { .. }) => {
      assert!(matches!(
        store.head(&checkpoint).await,
        Err(ObjErr::NotFound)
      ));
    }
    Err(err) => return Err(err.into()),
  }

  // Even a rejected open must leave an independent owner able to recover all rows.
  let mut clean = LsmCfg::new(SHARD, Epoch(3));
  clean.durability = DurabilityMode::SyncWal;
  let reader = Engine::open_with_cache(clean, store, MockHybridCache::default()).await?;
  assert_recovered(&reader).await
}

#[hio::test]
async fn st1_01_restored_objects_reject_a_short_same_epoch_manifest() -> TestResult {
  let source = write_and_truncate().await?;
  // Copy all persisted objects into a fresh store. Reusing a live store at
  // epoch 1 would hit its strict epoch fence before the second manifest read.
  let restored = MemObjStore::new();
  let page = source.list_page(&ListPageReq::prefix("", 16)).await?;
  assert!(!page.truncated);
  for meta in page.item_li {
    let raw = source.get(&meta.key).await?;
    restored
      .put(&meta.key, &raw.data, PutCond::if_absent())
      .await?;
  }
  check_short_listing(restored, LsmCfg::new(SHARD, Epoch(1))).await
}

#[hio::test]
async fn st1_01_takeover_must_not_checkpoint_a_short_manifest() -> TestResult {
  let store = write_and_truncate().await?;
  let mut cfg = LsmCfg::new(SHARD, Epoch(2));
  // With only edit 1 visible, persisting the new epoch would fold directly
  // into a checkpoint instead of conflicting with the existing edit 2.
  cfg.manifest_checkpoint_interval = 2;
  check_short_listing(store, cfg).await
}
