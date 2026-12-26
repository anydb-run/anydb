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
use anydb_kv_format::{EntryKind, MIN_BLOCK_SIZE, SstBuilder, SstMeta};
use anydb_kv_lsm::{LsmCfg, LsmEngine};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
use anydb_spi_type::Epoch;
use hio_cache::RegionCfg;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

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
  let disk = open_region_cache(driver.clone(), RegionCfg::new(&dir, 2, 16 * 1024)).await?;
  let cache = HybridCache::new(512 * 1024, disk, obj.clone());
  let mut cfg = LsmCfg::new(61, Epoch(1));
  cfg.block_size_byte = MIN_BLOCK_SIZE;

  let lsm = LsmEngine::open(cfg.clone(), obj.clone(), cache).await?;
  lsm.put(b"a".to_vec(), b"va".to_vec()).await?;
  let sst1 = lsm.flush().await?.ok_or("missing flush sst1")?;

  let ckpt = lsm.register_checkpoint(5_000, 1_000).await?;
  assert_eq!(ckpt.manifest_seq, 1);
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
  let disk2 = open_region_cache(driver, RegionCfg::new(&dir2, 2, 16 * 1024)).await?;
  let cache2 = HybridCache::new(512 * 1024, disk2, obj.clone());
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
