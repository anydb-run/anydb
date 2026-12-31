//! Regression tests for OS5_22 persisted Manifest read-view checkpoints in LsmEngine.

use core::cell::Cell;
use std::{
  env,
  error::Error,
  fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_format::{
  EntryKind, FilterKeyDomain, FormatErr, MIN_BLOCK_SIZE, Manifest, ManifestCheckpoint, SstBuilder,
  SstMeta, encode_manifest, shard_manifest_key,
};
use anydb_kv_lsm::{LsmCfg, LsmEngine, LsmErr};
use anydb_mock_cache::MockHybridCache;
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
use anydb_spi_type::Epoch;
use hio::{PlatDriver, buf::io_align};
use hio_cache::RegionCfg;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type Engine = LsmEngine<MemObjStore, PlatDriver, MockHybridCache>;

thread_local! {
  static DIR_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn next_dir(tag: &str) -> PathBuf {
  let seq = DIR_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let path = env::temp_dir().join(format!(
    "anydb-os522-lsm-{tag}-{}-{nonce}-{seq}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&path);
  let _ = fs::create_dir_all(&path);
  path
}

#[hio::test]
async fn os5_22_lsm_register_reopen_and_release_manifest_checkpoint() -> TestResult {
  let dir = next_dir("ckpt");
  let driver = hio::try_current_driver().ok_or("missing active hio driver")?;
  let obj = MemObjStore::new();
  let disk = open_region_cache(
    driver.clone(),
    RegionCfg::new(&dir, 2, 4 * io_align() as u64),
  )
  .await?;
  let cache = HybridCache::new(512 * 1024, disk);
  let mut cfg = LsmCfg::new(61, Epoch(1));
  cfg.block_size_byte = MIN_BLOCK_SIZE;

  let lsm = LsmEngine::open(cfg.clone(), obj.clone(), cache).await?;
  lsm.put(b"a".to_vec(), b"va".to_vec()).await?;
  let sst1 = lsm.flush().await?.ok_or("missing flush sst1")?;

  let ckpt = lsm.register_checkpoint(5_000, 1_000).await?;
  assert_eq!(ckpt.manifest_seq, 2);
  assert_eq!(ckpt.expire_wall_ms, 6_000);
  assert_eq!(ckpt.sst_id_li, vec![sst1.sst_id]);

  // Publish compaction replacing sst1 -> sst3 while checkpoint remains active.
  let mut builder = SstBuilder::new(MIN_BLOCK_SIZE).with_level(1)?;
  builder.push(b"a", EntryKind::Put, b"va2")?;
  let built = builder.finish()?;
  let sst3_key = ObjKey::parse(&format!("shard/61/sst/{:020}", 3_u64))?;
  obj
    .put(
      &sst3_key,
      &built.bytes,
      PutCond::fence("shard:61", Epoch(1)),
    )
    .await?;
  let sst3 = SstMeta::new(
    3,
    1,
    built.min_key,
    built.max_key,
    built.bytes.len() as u64,
    built.entry_cnt,
    FilterKeyDomain::FullKey,
  );
  let _ = lsm.publish_compaction(&[sst1.sst_id], vec![sst3]).await?;

  let snap = lsm.manifest_snapshot();
  assert_eq!(snap.checkpoints, vec![ckpt.clone()]);
  assert_eq!(
    snap.active_checkpoint_sst_ids(4_000).collect::<Vec<_>>(),
    vec![sst1.sst_id]
  );
  assert!(
    snap
      .active_checkpoint_sst_ids(6_000)
      .collect::<Vec<_>>()
      .is_empty()
  );

  lsm.mark_closed();

  let dir2 = next_dir("ckpt-reopen");
  let disk2 = open_region_cache(driver, RegionCfg::new(&dir2, 2, 4 * io_align() as u64)).await?;
  let cache2 = HybridCache::new(512 * 1024, disk2);
  let mut cfg2 = LsmCfg::new(61, Epoch(2));
  cfg2.block_size_byte = MIN_BLOCK_SIZE;
  let reopened = LsmEngine::open(cfg2, obj, cache2).await?;
  assert_eq!(reopened.manifest_snapshot().checkpoints, vec![ckpt.clone()]);

  reopened.release_checkpoint(ckpt.id).await?;
  assert!(reopened.manifest_snapshot().checkpoints.is_empty());

  reopened.mark_closed();
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::remove_dir_all(&dir2);
  Ok(())
}

async fn open_mock(obj: MemObjStore, epoch: u64) -> TestResult<Engine> {
  let mut cfg = LsmCfg::new(61, Epoch(epoch));
  cfg.manifest_checkpoint_interval = 1;
  Ok(Engine::open_with_cache(cfg, obj, MockHybridCache::default()).await?)
}

async fn flushed_engine() -> TestResult<(Engine, SstMeta)> {
  let engine = open_mock(MemObjStore::new(), 1).await?;
  engine.put(b"a".to_vec(), b"va".to_vec()).await?;
  let sst = engine.flush().await?.ok_or("missing flush sst")?;
  Ok((engine, sst))
}

#[hio::test]
async fn st1_16_late_release_of_dropped_checkpoint_spares_successor() -> TestResult {
  let obj = MemObjStore::new();
  let lsm = open_mock(obj.clone(), 1).await?;
  lsm.put(b"a".to_vec(), b"va".to_vec()).await?;
  let sst = lsm.flush().await?.ok_or("missing flush sst")?;
  let a = lsm.register_checkpoint(5_000, 1_000).await?;
  lsm.release_checkpoint(a.id).await?;
  let b = lsm.register_checkpoint(5_000, 2_000).await?;
  assert!(b.id > a.id);
  let snap = lsm.manifest_snapshot();
  assert_eq!(snap.checkpoints, vec![b.clone()]);
  assert_eq!(
    snap.active_checkpoint_sst_ids(3_000).collect::<Vec<_>>(),
    vec![sst.sst_id]
  );
  let edit_seq = snap.edit_seq;
  let obj_ver = lsm.manifest_obj_ver();
  // A late duplicate release must not spend an edit slot or a manifest version.
  lsm.release_checkpoint(a.id).await?;
  assert_eq!(lsm.manifest_snapshot().edit_seq, edit_seq);
  assert_eq!(lsm.manifest_obj_ver(), obj_ver);
  let snap = lsm.manifest_snapshot();
  assert_eq!(snap.checkpoints, vec![b.clone()]);
  assert_eq!(
    snap.active_checkpoint_sst_ids(3_000).collect::<Vec<_>>(),
    vec![sst.sst_id]
  );
  lsm.close().await?;

  // Reopen after the late release of A to verify B remains durably persisted.
  let reopened = open_mock(obj, 2).await?;
  let reopened_snap = reopened.manifest_snapshot();
  assert_eq!(reopened_snap.checkpoints, vec![b.clone()]);
  assert_eq!(
    reopened_snap
      .active_checkpoint_sst_ids(3_000)
      .collect::<Vec<_>>(),
    vec![sst.sst_id]
  );
  // Replaying the stale release of A after reopen must spend no edit and keep B.
  let reopened_ver = reopened.manifest_obj_ver();
  reopened.release_checkpoint(a.id).await?;
  assert_eq!(reopened.manifest_snapshot(), reopened_snap);
  assert_eq!(reopened.manifest_obj_ver(), reopened_ver);
  let reopened_seq = reopened_snap.edit_seq;
  reopened.release_checkpoint(b.id).await?;
  let after = reopened.manifest_snapshot();
  assert!(after.checkpoints.is_empty());
  assert!(after.active_checkpoint_sst_ids(3_000).next().is_none());
  assert_eq!(after.edit_seq, reopened_seq + 1);
  // Consecutive duplicate release of B must remain an idempotent no-op.
  let after_ver = reopened.manifest_obj_ver();
  reopened.release_checkpoint(b.id).await?;
  assert_eq!(reopened.manifest_snapshot().edit_seq, reopened_seq + 1);
  assert_eq!(reopened.manifest_obj_ver(), after_ver);
  reopened.mark_closed();
  Ok(())
}

#[hio::test]
async fn st1_16_late_release_after_generation_change_spares_successor() -> TestResult {
  let obj = MemObjStore::new();
  let lsm = open_mock(obj.clone(), 1).await?;
  lsm.put(b"a".to_vec(), b"va".to_vec()).await?;
  let sst = lsm.flush().await?.ok_or("missing flush sst")?;
  let a = lsm.register_checkpoint(5_000, 1_000).await?;
  lsm.release_checkpoint(a.id).await?;
  lsm.close().await?;

  let reopened = open_mock(obj, 2).await?;
  let b = reopened.register_checkpoint(5_000, 2_000).await?;
  assert!(b.id > a.id);
  let snap = reopened.manifest_snapshot();
  let edit_seq = snap.edit_seq;
  let obj_ver = reopened.manifest_obj_ver();
  reopened.release_checkpoint(a.id).await?;
  assert_eq!(reopened.manifest_snapshot().edit_seq, edit_seq);
  assert_eq!(reopened.manifest_obj_ver(), obj_ver);
  let snap = reopened.manifest_snapshot();
  assert_eq!(snap.checkpoints, vec![b.clone()]);
  assert_eq!(
    snap.active_checkpoint_sst_ids(3_000).collect::<Vec<_>>(),
    vec![sst.sst_id]
  );
  reopened.mark_closed();
  Ok(())
}

#[hio::test]
async fn st1_16_late_release_after_expiry_eviction_spares_successor() -> TestResult {
  let (lsm, sst) = flushed_engine().await?;
  let a = lsm.register_checkpoint(1_000, 1_000).await?;
  assert_eq!(a.expire_wall_ms, 2_000);
  let b = lsm.register_checkpoint(5_000, 5_000).await?;
  assert!(b.id > a.id);
  let snap = lsm.manifest_snapshot();
  assert_eq!(snap.checkpoints, vec![b.clone()]);
  assert_eq!(
    snap.active_checkpoint_sst_ids(6_000).collect::<Vec<_>>(),
    vec![sst.sst_id]
  );
  let edit_seq = snap.edit_seq;
  let obj_ver = lsm.manifest_obj_ver();
  lsm.release_checkpoint(a.id).await?;
  assert_eq!(lsm.manifest_snapshot().edit_seq, edit_seq);
  assert_eq!(lsm.manifest_obj_ver(), obj_ver);
  assert_eq!(lsm.manifest_snapshot().checkpoints, vec![b.clone()]);
  lsm.release_checkpoint(b.id).await?;
  assert!(lsm.manifest_snapshot().checkpoints.is_empty());
  lsm.mark_closed();
  Ok(())
}

#[hio::test]
async fn st1_16_u64_max_edit_seq_rejects_checkpoint_writes() -> TestResult {
  let obj = MemObjStore::new();
  let ckpt = ManifestCheckpoint {
    id: 9,
    manifest_seq: u64::MAX,
    expire_wall_ms: u64::MAX,
    sst_id_li: Vec::new(),
  };
  let manifest = Manifest {
    shard_id: 61,
    epoch: 2,
    edit_seq: u64::MAX,
    next_sst_id: 1,
    wal_flushed_seq: 0,
    low_watermark_seq: 0,
    sst_li: Vec::new(),
    checkpoints: vec![ckpt.clone()],
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  };
  obj
    .put(
      &ObjKey::parse(&shard_manifest_key(61))?,
      &encode_manifest(&manifest)?,
      PutCond::overwrite(),
    )
    .await?;
  let lsm = open_mock(obj, 2).await?;
  let before = lsm.manifest_snapshot();
  assert_eq!(before.edit_seq, u64::MAX);
  assert_eq!(before.checkpoints, vec![ckpt.clone()]);
  let registered = lsm.register_checkpoint(5_000, 1_000).await;
  assert!(matches!(
    registered,
    Err(LsmErr::Format(FormatErr::InvalidBlock(_)))
  ));
  let released = lsm.release_checkpoint(ckpt.id).await;
  assert!(matches!(
    released,
    Err(LsmErr::Format(FormatErr::InvalidBlock(_)))
  ));
  assert_eq!(lsm.manifest_snapshot(), before);
  lsm.mark_closed();
  Ok(())
}

#[hio::test]
async fn st1_16_already_issued_checkpoint_identity_is_refused() -> TestResult {
  let obj = MemObjStore::new();
  let issued = ManifestCheckpoint {
    id: 6,
    manifest_seq: 5,
    expire_wall_ms: u64::MAX,
    sst_id_li: Vec::new(),
  };
  let manifest = Manifest {
    shard_id: 61,
    epoch: 2,
    edit_seq: 5,
    next_sst_id: 1,
    wal_flushed_seq: 0,
    low_watermark_seq: 0,
    sst_li: Vec::new(),
    checkpoints: vec![issued.clone()],
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  };
  obj
    .put(
      &ObjKey::parse(&shard_manifest_key(61))?,
      &encode_manifest(&manifest)?,
      PutCond::overwrite(),
    )
    .await?;
  let lsm = open_mock(obj, 2).await?;
  // The next edit would reuse identity 6, so registration must refuse to issue.
  let registered = lsm.register_checkpoint(5_000, 1_000).await;
  assert!(matches!(
    registered,
    Err(LsmErr::ManifestConflict { version: 6 })
  ));
  assert_eq!(lsm.manifest_snapshot().checkpoints, vec![issued]);
  lsm.mark_closed();
  Ok(())
}
