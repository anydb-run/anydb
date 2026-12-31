//! IN-8 regression tests for full-segment preallocation, `FS_NOCOW_FL` safety, and WAL extent preallocation.

use core::error::Error;
use std::{
  env::temp_dir,
  fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{
  CATALOG_DIR, CATALOG_WAL_FILE, DiskCfg, DiskObjStore, SyncPolicy, vol::DirSegVol,
};
use anydb_spi_obj::{ChecksumAlg, DeleteCond, ObjErr, ObjKey, ObjStore, PutCond, VolStore};
use hio::Runtime;

type TestResult = Result<(), Box<dyn Error>>;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-in8-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[test]
fn in8_dir_seg_vol_preallocates_full_segment_on_creation_and_clamps_tail() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("seg-prealloc"));
    let seg_bytes = 64 * 1024_u64;
    let cap = seg_bytes + 16 * 1024;
    let vol = DirSegVol::open(&dir.0, 4096, seg_bytes, cap).await?;

    let frame0 = vec![0xA1_u8; 4096];
    let frame1 = vec![0xB2_u8; 4096];
    let frame2 = vec![0xC3_u8; 4096];
    let tail_frame = vec![0xD4_u8; 4096];

    assert_eq!(vol.write_at(0, &frame0).await?, 4096);
    assert!(vol.is_dir_dirty());
    let seg0_path = dir.0.join("seg_000000.dat");
    assert_eq!(
      fs::metadata(&seg0_path)?.len(),
      seg_bytes,
      "new segment must preallocate full seg_bytes on first write"
    );

    vol.flush().await?;
    assert!(!vol.is_dir_dirty());

    assert_eq!(vol.write_at(4096, &frame1).await?, 4096);
    assert_eq!(vol.write_at(8192, &frame2).await?, 4096);
    assert_eq!(fs::metadata(&seg0_path)?.len(), seg_bytes);

    // Tail segment beyond seg_bytes must clamp preallocation to remaining volume capacity.
    assert_eq!(vol.write_at(seg_bytes, &tail_frame).await?, 4096);
    let seg1_path = dir.0.join("seg_000001.dat");
    assert_eq!(fs::metadata(&seg1_path)?.len(), 16 * 1024);
    vol.flush().await?;
    drop(vol);

    let reopened = DirSegVol::open(&dir.0, 4096, seg_bytes, cap).await?;
    assert_eq!(reopened.capacity_byte(), cap);
    let mut buf = vec![0_u8; 4096];
    reopened.read_at(0, &mut buf).await?;
    assert_eq!(buf, frame0);
    reopened.read_at(4096, &mut buf).await?;
    assert_eq!(buf, frame1);
    reopened.read_at(8192, &mut buf).await?;
    assert_eq!(buf, frame2);
    reopened.read_at(seg_bytes, &mut buf).await?;
    assert_eq!(buf, tail_frame);
    Ok(())
  }))
}

#[test]
fn in8_sync_data_puts_preserve_wal_size_bounds_and_crash_recovery() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("sync-wal"));
    let seg_bytes = 256 * 1024_u64;
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 4096,
      sync_policy: SyncPolicy::SyncData,
      checksum_alg: ChecksumAlg::Crc32c,
    };

    let store = DiskObjStore::open_with_raw_probe(cfg.clone(), None, seg_bytes).await?;
    for i in 0..32_u32 {
      let key = ObjKey::parse(&format!("in8/k/{i:02}"))?;
      let val = format!("payload-{i:02}").into_bytes();
      store.put(&key, &val, PutCond::if_absent()).await?;
    }
    let del_key = ObjKey::parse("in8/k/07")?;
    assert!(store.delete(&del_key, DeleteCond::any()).await?);

    let seg0_path = dir.0.join("segments").join("seg_000000.dat");
    assert_eq!(fs::metadata(&seg0_path)?.len(), seg_bytes);

    let wal_path = dir.0.join(CATALOG_DIR).join(CATALOG_WAL_FILE);
    let pre_ckpt_wal_len = fs::metadata(&wal_path)?.len();
    assert!(
      pre_ckpt_wal_len > 0 && pre_ckpt_wal_len < 64 * 1024,
      "catalog.wal logical size must reflect actual frames, got {pre_ckpt_wal_len}"
    );

    store.checkpoint_catalog().await?;
    assert_eq!(fs::metadata(&wal_path)?.len(), 0);
    drop(store);

    let reopened = DiskObjStore::open(cfg).await?;
    assert!(matches!(
      reopened.head(&del_key).await,
      Err(ObjErr::NotFound)
    ));
    for i in 0..32_u32 {
      if i == 7 {
        continue;
      }
      let key = ObjKey::parse(&format!("in8/k/{i:02}"))?;
      assert_eq!(
        reopened.get(&key).await?.data,
        format!("payload-{i:02}").into_bytes()
      );
    }
    Ok(())
  }))
}
