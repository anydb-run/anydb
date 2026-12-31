//! Regressions for OS5_24: Manifest bounded-retry convergence on concurrent pruning,
//! real gap failure, and decoupling synchronous manifest GC from `LsmEngine::close()`.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::Pin,
};
use std::{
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
  FilterKeyDomain, FormatErr, MAX_MANIFEST_LOAD_ATTEMPTS, Manifest, SstMeta, VersionEdit,
  encode_manifest, encode_version_edit, manifest_edit_key, manifest_edit_prefix,
  shard_manifest_key,
};
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, LsmErr};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::{PlatDriver, buf::io_align};
use hio_cache::{AlwaysAdmit, HybridCfg, RegionCache, RegionCfg, WritePolicy};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type ListHook =
  Rc<RefCell<Option<Box<dyn FnMut() -> Pin<Box<dyn Future<Output = ObjResult<()>>>>>>>>;

fn order_fixture(id: u64, lo: &[u8], hi: &[u8]) -> SstMeta {
  SstMeta::new(
    id,
    0,
    lo.to_vec(),
    hi.to_vec(),
    64,
    1,
    FilterKeyDomain::FullKey,
  )
}

#[derive(Clone, Default)]
struct RaceInterceptObj {
  inner: MemObjStore,
  manifest_get_cnt: Rc<Cell<usize>>,
  before_fence_get_cnt: Rc<Cell<usize>>,
  on_edit_list_once: ListHook,
  edit_list_calls: Rc<Cell<usize>>,
}

impl ObjStreamStore for RaceInterceptObj {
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

impl ObjStore for RaceInterceptObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if key.as_str().ends_with("/manifest") {
      self
        .manifest_get_cnt
        .set(self.manifest_get_cnt.get().saturating_add(1));
    }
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
    if req.prefix.as_ref().ends_with("/manifest.edit/") {
      let n = self.edit_list_calls.get().saturating_add(1);
      self.edit_list_calls.set(n);
      if n == 1 {
        let hook = self.on_edit_list_once.borrow_mut().take();
        if let Some(mut hook) = hook {
          hook().await?;
        }
      }
    }
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.before_fence_get_cnt.set(self.manifest_get_cnt.get());
    self.inner.fence_epoch(scope, epoch).await
  }
}

async fn open_test_cache(tag: &str) -> TestResult<(PathBuf, HybridCache<PlatDriver>)> {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-os5-24-lsm-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  let driver = hio::try_current_driver().ok_or("missing active hio driver")?;
  let disk: RegionCache<PlatDriver> =
    open_region_cache(driver, RegionCfg::new(&dir, 2, 4 * io_align() as u64)).await?;
  let mut hcfg = HybridCfg::new(512 * 1024);
  hcfg.write_policy = WritePolicy::WriteOnEviction;
  let cache = HybridCache::with_cfg(hcfg, disk, HybridAdmit::Always(AlwaysAdmit));
  Ok((dir, cache))
}

#[hio::test]
async fn os5_24_lsm_open_converges_on_concurrent_checkpoint_prune() -> TestResult {
  let shard_id = 61_u64;
  let obj = RaceInterceptObj::default();

  let ckpt64 = Manifest {
    shard_id,
    epoch: 1,
    edit_seq: 64,
    next_sst_id: 65,
    wal_flushed_seq: 0,
    low_watermark_seq: 0,
    sst_li: vec![order_fixture(64, b"a", b"m")],
    checkpoints: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  };
  let mkey = ObjKey::parse(&shard_manifest_key(shard_id))?;
  obj
    .put(&mkey, &encode_manifest(&ckpt64)?, PutCond::overwrite())
    .await?;
  let e65 = VersionEdit {
    shard_id,
    edit_seq: 65,
    epoch: 1,
    next_sst_id: 66,
    wal_flushed_seq: 0,
    low_watermark_seq: 0,
    add_sst_li: vec![order_fixture(65, b"n", b"z")],
    del_sst_id_li: Vec::new(),
    add_checkpoints: Vec::new(),
    del_checkpoint_id_li: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  };
  obj
    .put(
      &ObjKey::parse(&manifest_edit_key(shard_id, 65))?,
      &encode_version_edit(&e65)?,
      PutCond::overwrite(),
    )
    .await?;

  // Right after open() reads checkpoint 64 and issues its first edit listing, advance checkpoint
  // to 128, prune 65..=128, and publish edit 129.
  let inner_c = obj.inner.clone();
  *obj.on_edit_list_once.borrow_mut() = Some(Box::new(move || {
    let inner_c = inner_c.clone();
    Box::pin(async move {
      let ckpt128 = Manifest {
        shard_id,
        epoch: 1,
        edit_seq: 128,
        next_sst_id: 129,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        sst_li: vec![order_fixture(128, b"a", b"m")],
        checkpoints: Vec::new(),
        reserved_sst_floor: 0,
        wal_replay_seq: 0,
      };
      let e129 = VersionEdit {
        shard_id,
        edit_seq: 129,
        epoch: 1,
        next_sst_id: 130,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        add_sst_li: vec![order_fixture(129, b"n", b"z")],
        del_sst_id_li: Vec::new(),
        add_checkpoints: Vec::new(),
        del_checkpoint_id_li: Vec::new(),
        reserved_sst_floor: 0,
        wal_replay_seq: 0,
      };
      let ckpt_bytes = encode_manifest(&ckpt128).map_err(|_| ObjErr::InvalidKey)?;
      let edit_bytes = encode_version_edit(&e129).map_err(|_| ObjErr::InvalidKey)?;
      let mk = ObjKey::parse(&shard_manifest_key(shard_id))?;
      let ek65 = ObjKey::parse(&manifest_edit_key(shard_id, 65))?;
      let ek129 = ObjKey::parse(&manifest_edit_key(shard_id, 129))?;
      inner_c.put(&mk, &ckpt_bytes, PutCond::overwrite()).await?;
      let _ = inner_c.delete(&ek65, DeleteCond::any()).await?;
      inner_c
        .put(&ek129, &edit_bytes, PutCond::overwrite())
        .await?;
      Ok(())
    })
  }));

  let (dir, cache) = open_test_cache("converge").await?;
  let eng = LsmEngine::open(LsmCfg::new(shard_id, Epoch(2)), obj.clone(), cache).await?;
  let snap = eng.manifest_snapshot();
  assert_eq!(snap.edit_seq, 130);
  assert_eq!(snap.epoch, 2);
  let mut ids: Vec<u64> = snap.sst_li.iter().map(|m| m.sst_id).collect();
  ids.sort_unstable();
  assert_eq!(ids, vec![128, 129]);
  // Two attempts to converge before fencing, then one authoritative post-fence read.
  assert_eq!(obj.before_fence_get_cnt.get(), 2);
  assert_eq!(obj.manifest_get_cnt.get(), 3);

  let _ = fs::remove_dir_all(dir);
  Ok(())
}

#[hio::test]
async fn os5_24_lsm_open_rejects_real_gap_after_bounded_retries() -> TestResult {
  let shard_id = 62_u64;
  let obj = RaceInterceptObj::default();

  let ckpt64 = Manifest {
    shard_id,
    epoch: 1,
    edit_seq: 64,
    next_sst_id: 65,
    wal_flushed_seq: 0,
    low_watermark_seq: 0,
    sst_li: vec![order_fixture(64, b"a", b"m")],
    checkpoints: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  };
  obj
    .put(
      &ObjKey::parse(&shard_manifest_key(shard_id))?,
      &encode_manifest(&ckpt64)?,
      PutCond::overwrite(),
    )
    .await?;
  // Write 66 without 65 so there is a real uncheckpointed gap.
  let e66 = VersionEdit {
    shard_id,
    edit_seq: 66,
    epoch: 1,
    next_sst_id: 67,
    wal_flushed_seq: 0,
    low_watermark_seq: 0,
    add_sst_li: vec![order_fixture(66, b"n", b"z")],
    del_sst_id_li: Vec::new(),
    add_checkpoints: Vec::new(),
    del_checkpoint_id_li: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  };
  obj
    .put(
      &ObjKey::parse(&manifest_edit_key(shard_id, 66))?,
      &encode_version_edit(&e66)?,
      PutCond::overwrite(),
    )
    .await?;

  let (dir, cache) = open_test_cache("gap").await?;
  let err = LsmEngine::open(LsmCfg::new(shard_id, Epoch(2)), obj.clone(), cache)
    .await
    .err();
  assert!(matches!(
    err,
    Some(LsmErr::Format(FormatErr::InvalidBlock(_)))
  ));
  assert_eq!(obj.manifest_get_cnt.get(), MAX_MANIFEST_LOAD_ATTEMPTS);

  let _ = fs::remove_dir_all(dir);
  Ok(())
}

#[hio::test]
async fn os5_24_close_does_not_sync_gc_manifest_edits() -> TestResult {
  let shard_id = 63_u64;
  let obj = RaceInterceptObj::default();
  let (dir, cache) = open_test_cache("close-no-gc").await?;
  let mut cfg = LsmCfg::new(shard_id, Epoch(1));
  cfg.durability = DurabilityMode::AsyncBatch;
  cfg.manifest_checkpoint_interval = 2;
  let eng = LsmEngine::open(cfg, obj.clone(), cache).await?;

  for i in 0..4_u32 {
    eng
      .put(
        format!("k{i:02}").into_bytes(),
        format!("v{i:02}").into_bytes(),
      )
      .await?;
    let _ = eng.flush().await?;
  }
  eng.close().await?;

  // Edits covered by intermediate checkpoints remain intact across close(), deferring cleanup
  // to background manifest_gc or explicit gc_manifest_edits().
  let page = obj
    .list_page(&ListPageReq {
      prefix: Box::from(manifest_edit_prefix(shard_id)),
      start_after: None,
      limit: 64,
    })
    .await?;
  assert!(page.item_li.len() >= 2);

  let _ = fs::remove_dir_all(dir);
  Ok(())
}
