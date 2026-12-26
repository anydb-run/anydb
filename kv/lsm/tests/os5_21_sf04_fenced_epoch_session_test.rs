//! Regression tests for `OS5_21` (zombie-writer fenced delete + durable open epoch)
//! and `SF04` (`ObjReadSession` single-resolution cold point lookup in `LsmEngine`).

use core::{cell::Cell, error::Error, future::Future};
use std::rc::Rc;

use anydb_kv_format::{
  CompressionKind, EntryKind, ManifestLimits, ManifestLoadErr, SstBuilder, SstMeta,
  load_manifest_with_edits, manifest_edit_key, manifest_edit_prefix, shard_manifest_key,
};
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, LsmErr, wal_key_str};
use anydb_mock_cache::{MockCacheCfg, MockHybridCache};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListCursor, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjReadSession,
  ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;
use hio::PlatDriver;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[derive(Clone, Default)]
struct SessionTrackObj {
  inner: MemObjStore,
  open_session_cnt: Rc<Cell<usize>>,
  session_range_cnt: Rc<Cell<usize>>,
  raw_range_cnt: Rc<Cell<usize>>,
}

impl SessionTrackObj {
  fn reset_read_counts(&self) {
    self.open_session_cnt.set(0);
    self.session_range_cnt.set(0);
    self.raw_range_cnt.set(0);
  }
}

impl ObjStreamStore for SessionTrackObj {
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

impl ObjStore for SessionTrackObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.raw_range_cnt.set(self.raw_range_cnt.get() + 1);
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

  async fn open_read_session(&self, key: &ObjKey) -> ObjResult<ObjReadSession> {
    self.open_session_cnt.set(self.open_session_cnt.get() + 1);
    let meta = self.inner.head(key).await?;
    Ok(ObjReadSession::with_locator(
      key.clone(),
      meta,
      Rc::from(key.as_str().as_bytes()),
    ))
  }

  async fn range_read_with_session(
    &self,
    session: &ObjReadSession,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    self.session_range_cnt.set(self.session_range_cnt.get() + 1);
    let Some(raw) = session.locator_bytes() else {
      return Err(ObjErr::Protocol("expected populated read session".into()));
    };
    assert_eq!(raw, session.key().as_str().as_bytes());
    self.inner.range_read(session.key(), range).await
  }
}

async fn load_raw_manifest_epoch(obj: &MemObjStore, shard_id: u64) -> TestResult<u64> {
  let m_key = ObjKey::parse(&shard_manifest_key(shard_id))?;
  let prefix = manifest_edit_prefix(shard_id);
  let loaded = load_manifest_with_edits(
    shard_id,
    ManifestLimits::default(),
    || async {
      match obj.get(&m_key).await {
        Ok(raw) => Ok(Some((raw.meta.version, raw.data))),
        Err(ObjErr::NotFound) => Ok(None),
        Err(e) => Err(e),
      }
    },
    |after_seq| {
      let pfx = prefix.clone();
      async move {
        let mut cursor =
          (after_seq > 0).then(|| ListCursor::new(manifest_edit_key(shard_id, after_seq)));
        let mut edits = Vec::new();
        loop {
          let page = obj
            .list_page(&ListPageReq {
              prefix: pfx.clone().into_boxed_str(),
              start_after: cursor.take(),
              limit: 64,
            })
            .await?;
          for item in page.item_li {
            if let Ok(seq) = anydb_kv_format::parse_manifest_edit_seq(&pfx, item.key.as_str()) {
              edits.push((seq, item.key));
            }
          }
          if !page.truncated {
            break;
          }
          cursor = page.next_cursor;
        }
        Ok(edits)
      }
    },
    |key| {
      let key = key.clone();
      async move {
        match obj.get(&key).await {
          Ok(raw) => Ok(Some(raw.data)),
          Err(ObjErr::NotFound) => Ok(None),
          Err(e) => Err(e),
        }
      }
    },
  )
  .await
  .map_err(|e| match e {
    ManifestLoadErr::Format(f) => format!("format error: {f}"),
    ManifestLoadErr::Storage(s) => format!("storage error: {s}"),
  })?
  .ok_or("expected persisted manifest or edit after open")?;
  Ok(loaded.manifest.epoch)
}

#[hio::test]
async fn os5_21_open_persists_epoch_durably_without_writes_and_blocks_zombie_deletes() -> TestResult
{
  let obj = SessionTrackObj::default();
  let shard_id = 71_u64;

  // 1. Fresh open with zero puts/flushes persists epoch=1 to object storage immediately.
  let mut cfg1 = LsmCfg::new(shard_id, Epoch(1));
  cfg1.durability = DurabilityMode::SyncWal;
  cfg1.manifest_checkpoint_interval = 2;
  let eng1 = LsmEngine::<_, PlatDriver, _>::open_with_cache(
    cfg1,
    obj.clone(),
    MockHybridCache::new(MockCacheCfg::default()),
  )
  .await?;
  assert_eq!(load_raw_manifest_epoch(&obj.inner, shard_id).await?, 1);

  // Produce sealed WAL segment + checkpointed Manifest with pruneable obsolete edits.
  eng1.put(b"k1".to_vec(), b"v1".to_vec()).await?;
  let _ = eng1.flush().await?;
  eng1.put(b"k2".to_vec(), b"v2".to_vec()).await?;
  let _ = eng1.flush().await?;
  eng1.put(b"k3".to_vec(), b"v3".to_vec()).await?;
  let _ = eng1.flush().await?;
  eng1.advance_low_watermark(4).await?;

  let wal1_key = ObjKey::parse(&wal_key_str(shard_id, 1))?;
  assert!(obj.inner.head(&wal1_key).await.is_ok());
  let edit1_key = ObjKey::parse(&manifest_edit_key(shard_id, 1))?;
  assert!(obj.inner.head(&edit1_key).await.is_ok());

  // 2. Node B opens with Epoch(2) and zero writes: persisted Manifest epoch becomes 2 immediately.
  let mut cfg2 = LsmCfg::new(shard_id, Epoch(2));
  cfg2.manifest_checkpoint_interval = 2;
  let _eng2 = LsmEngine::<_, PlatDriver, _>::open_with_cache(
    cfg2,
    obj.clone(),
    MockHybridCache::new(MockCacheCfg::default()),
  )
  .await?;
  assert_eq!(load_raw_manifest_epoch(&obj.inner, shard_id).await?, 2);

  // 3. Resumed zombie writer A (epoch=1) must fail with LsmErr::Fenced on WAL and edit deletes.
  assert!(matches!(
    eng1.truncate_wal_before(4).await,
    Err(LsmErr::Fenced {
      expected: Epoch(2),
      actual: Epoch(1),
    })
  ));
  assert!(matches!(
    eng1.gc_manifest_edits().await,
    Err(LsmErr::Fenced {
      expected: Epoch(2),
      actual: Epoch(1),
    })
  ));
  assert!(obj.inner.head(&wal1_key).await.is_ok());
  assert!(obj.inner.head(&edit1_key).await.is_ok());
  Ok(())
}

#[hio::test]
async fn sf04_cold_point_lookup_opens_single_read_session_across_all_blocks() -> TestResult {
  let obj = SessionTrackObj::default();
  let shard_id = 72_u64;

  // Build an SST > 64 KiB so filter/index/data span multiple block loads on cold get.
  let mut builder = SstBuilder::new(4096)
    .with_level(1)?
    .with_compression(CompressionKind::Raw);
  for i in 0..800_u32 {
    let key = format!("sf04_k_{i:04}");
    let val = format!("sf04_val_{i:04}_{}", "x".repeat(120));
    builder.push(key.as_bytes(), EntryKind::Put, val.as_bytes())?;
  }
  let built = builder.finish()?;
  assert!(built.bytes.len() > 80 * 1024);

  let sst_key = ObjKey::parse(&format!("shard/{shard_id}/sst/{:020}", 1))?;
  obj
    .put(
      &sst_key,
      &built.bytes,
      PutCond::fence(format!("shard:{shard_id}"), Epoch(1)),
    )
    .await?;

  let cfg = LsmCfg::new(shard_id, Epoch(1));
  let eng = LsmEngine::<_, PlatDriver, _>::open_with_cache(
    cfg,
    obj.clone(),
    MockHybridCache::new(MockCacheCfg::default()),
  )
  .await?;
  let sst_meta = SstMeta::new(
    1,
    1,
    built.min_key,
    built.max_key,
    built.bytes.len() as u64,
    built.entry_cnt,
  );
  eng
    .publish_compaction(&[sst_meta.sst_id], vec![sst_meta.clone()])
    .await
    .ok();
  // Seed SST via flush/manifest directly when publish_compaction rejects empty inputs:
  // reopen over persisted manifest containing sst_id=1.
  drop(eng);

  let manifest = anydb_kv_format::Manifest {
    shard_id,
    epoch: 1,
    edit_seq: 2,
    next_sst_id: 2,
    wal_flushed_seq: 0,
    low_watermark_seq: 0,
    sst_li: vec![sst_meta],
    checkpoints: Vec::new(),
  };
  let m_bytes = anydb_kv_format::encode_manifest(&manifest)?;
  let m_key = ObjKey::parse(&shard_manifest_key(shard_id))?;
  obj.put(&m_key, &m_bytes, PutCond::overwrite()).await?;

  let eng = LsmEngine::<_, PlatDriver, _>::open_with_cache(
    LsmCfg::new(shard_id, Epoch(2)),
    obj.clone(),
    MockHybridCache::new(MockCacheCfg::default()),
  )
  .await?;

  obj.reset_read_counts();
  let got = eng.get(b"sf04_k_0512").await?;
  assert!(got.is_some());
  assert_eq!(
    obj.open_session_cnt.get(),
    1,
    "cold point lookup must open at most one ObjReadSession"
  );
  assert!(obj.session_range_cnt.get() >= 2);
  assert_eq!(
    obj.raw_range_cnt.get(),
    0,
    "point lookup blocks must go through ObjReadSession, not unpinned range_read"
  );

  // Subsequent warm cache hit requires zero session opens and zero origin reads.
  obj.reset_read_counts();
  assert_eq!(eng.get(b"sf04_k_0512").await?, got);
  assert_eq!(obj.open_session_cnt.get(), 0);
  assert_eq!(obj.session_range_cnt.get(), 0);
  Ok(())
}
