//! Regression tests for SY1_35: explicit `DirSegVol` page-cache bypass and `O_DIRECT` policies.

use core::error::Error;
use std::{
  env::temp_dir,
  fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{
  DirCacheMode, DiskCfg, DiskObjStore, SyncPolicy,
  vol::{DirSegVol, dir::DEFAULT_DIR_SEG_BYTES},
};
use anydb_spi_obj::{ChecksumAlg, ObjKey, ObjStore, PutCond, VolErr, VolStore};
use hio::Runtime;
use hio_buf::io_align;

type TestResult = Result<(), Box<dyn Error>>;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-sy1-35-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[test]
fn sy1_35_dir_seg_vol_default_and_explicit_cache_modes() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    // 1. Default `DirSegVol::open` selects `DirectPreferred` and handles aligned I/O cleanly.
    let dir_def = CleanDir(temp_root("default"));
    let seg_bytes = 64 * 1024_u64;
    let vol_def = DirSegVol::open(&dir_def.0, 4096, seg_bytes, seg_bytes * 4).await?;
    assert_eq!(vol_def.cache_mode(), DirCacheMode::DirectPreferred);

    let payload: Vec<u8> = (0..16 * 1024_usize).map(|i| (i % 251) as u8).collect();
    assert_eq!(vol_def.write_at(4096, &payload).await?, payload.len());
    vol_def.flush().await?;
    let mut out = vec![0_u8; payload.len()];
    assert_eq!(vol_def.read_at(4096, &mut out).await?, out.len());
    assert_eq!(out, payload);

    // 2. Sub-page alignment under `StrictDirect` must fail closed before opening any file.
    let dir_unaligned = CleanDir(temp_root("strict-unaligned"));
    let unaligned_err = DirSegVol::open_with_cache_mode(
      &dir_unaligned.0,
      512,
      64 * 1024,
      128 * 1024,
      DirCacheMode::StrictDirect,
    )
    .await
    .err();
    assert!(
      matches!(unaligned_err, Some(VolErr::Unaligned { .. })),
      "StrictDirect with sub-page align must fail with VolErr::Unaligned, got {unaligned_err:?}"
    );

    // 3. Explicit `NoCache` and `Buffered` modes roundtrip through `DiskObjStore`.
    for (tag, mode) in [
      ("nocache", DirCacheMode::NoCache),
      ("buffered", DirCacheMode::Buffered),
    ] {
      let root = CleanDir(temp_root(tag));
      let cfg = DiskCfg {
        root: root.0.clone(),
        block_byte: 4096,
        sync_policy: SyncPolicy::Buffered,
        checksum_alg: ChecksumAlg::Crc32c,
      };
      let store =
        DiskObjStore::open_with_dir_cache_mode(cfg.clone(), None, DEFAULT_DIR_SEG_BYTES, mode)
          .await?;
      let k = ObjKey::parse(&format!("sy1_35/{tag}"))?;
      let data = vec![0x5C_u8; 32 * 1024];
      store.put(&k, &data, PutCond::if_absent()).await?;
      drop(store);

      let reopened =
        DiskObjStore::open_with_dir_cache_mode(cfg, None, DEFAULT_DIR_SEG_BYTES, mode).await?;
      assert_eq!(reopened.get(&k).await?.data, data);
    }
    Ok(())
  }))
}

#[test]
fn sy1_35_strict_direct_honors_filesystem_o_direct_without_silent_fallback() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir_pref = CleanDir(temp_root("probe-pref"));
    let page = io_align();
    let seg_bytes = (page as u64 * 4).max(64 * 1024);
    let pref = DirSegVol::open_with_cache_mode(
      &dir_pref.0,
      page as u32,
      seg_bytes,
      seg_bytes * 2,
      DirCacheMode::DirectPreferred,
    )
    .await?;
    let block = vec![0x7E_u8; page * 2];
    assert_eq!(pref.write_at(0, &block).await?, block.len());
    let fs_supports_direct = pref.is_direct_io();

    let dir_strict = CleanDir(temp_root("probe-strict"));
    let strict_vol = DirSegVol::open_with_cache_mode(
      &dir_strict.0,
      page as u32,
      seg_bytes,
      seg_bytes * 2,
      DirCacheMode::StrictDirect,
    )
    .await?;
    assert!(strict_vol.is_direct_io());

    let strict_write = strict_vol.write_at(0, &block).await;
    if fs_supports_direct {
      assert_eq!(strict_write?, block.len());
      let mut got = vec![0_u8; block.len()];
      assert_eq!(strict_vol.read_at(0, &mut got).await?, got.len());
      assert_eq!(got, block);
      strict_vol.flush().await?;

      let store_dir = CleanDir(temp_root("store-strict"));
      let cfg = DiskCfg {
        root: store_dir.0.clone(),
        block_byte: page as u32,
        sync_policy: SyncPolicy::Buffered,
        checksum_alg: ChecksumAlg::Crc32c,
      };
      let store = DiskObjStore::open_with_dir_cache_mode(
        cfg.clone(),
        None,
        seg_bytes,
        DirCacheMode::StrictDirect,
      )
      .await?;
      let key = ObjKey::parse("sy1_35/strict")?;
      store.put(&key, &block, PutCond::if_absent()).await?;
      drop(store);

      let reopened =
        DiskObjStore::open_with_dir_cache_mode(cfg, None, seg_bytes, DirCacheMode::StrictDirect)
          .await?;
      assert_eq!(reopened.get(&key).await?.data, block);
    } else {
      assert!(
        matches!(strict_write, Err(VolErr::Io(_))),
        "StrictDirect must error when backing filesystem rejects O_DIRECT: {strict_write:?}"
      );
      assert!(!pref.is_direct_io());
    }
    Ok(())
  }))
}
