//! Regression tests for R5L5_03 (lock-guarded tmp cleanup) and R5L5_06 (manifest version check).

use core::{
  error::Error,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{
  env::temp_dir,
  fs::{self, OpenOptions},
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{
  CATALOG_DIR, CATALOG_IDX_TMP_FILE, CATALOG_LOCK_FILE, DiskCfg, DiskObjStore, SyncPolicy,
};
use anydb_spi_obj::{ChecksumAlg, ObjErr, ObjKey, ObjStore, PutCond};
use crc32c_simd::crc32c;
use hio::{Runtime, time::sleep, yield_now};

type TestResult = Result<(), Box<dyn Error>>;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-r5l5-03-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[test]
fn r5l5_03_concurrent_open_preserves_tmp_until_catalog_lock_released() -> TestResult {
  let dir = CleanDir(temp_root("lock-tmp"));
  let cfg = DiskCfg {
    root: dir.0.clone(),
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  };

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open(cfg.clone()).await?;
    let k = ObjKey::parse("r5l5_03/seed")?;
    store.put(&k, b"seed-payload", PutCond::if_absent()).await?;
    let _ = store.checkpoint_catalog().await?;
    drop(store);

    let cat_dir = dir.0.join(CATALOG_DIR);
    let idx_tmp = cat_dir.join(CATALOG_IDX_TMP_FILE);
    let man_tmp = cat_dir.join("catalog.man.tmp");
    let seg_tmp = cat_dir.join("lsm_000099.idx.tmp");
    let vol_tmp = cat_dir.join("vol_bind.bin.tmp");
    let orphan_seg = cat_dir.join("lsm_000098.idx");
    fs::write(&idx_tmp, b"in-flight-idx-tmp")?;
    fs::write(&man_tmp, b"in-flight-man-tmp")?;
    fs::write(&seg_tmp, b"in-flight-seg-tmp")?;
    fs::write(&vol_tmp, b"in-flight-vol-tmp")?;
    fs::write(&orphan_seg, b"orphan-unreferenced-seg")?;

    let lock_file = OpenOptions::new()
      .create(true)
      .write(true)
      .truncate(false)
      .open(cat_dir.join(CATALOG_LOCK_FILE))?;
    lock_file.lock()?;

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut open_fut = pin!(DiskObjStore::open(cfg));
    for _ in 0..8 {
      assert!(
        matches!(open_fut.as_mut().poll(&mut cx), Poll::Pending),
        "open must block while external catalog.lock is held"
      );
      assert!(
        idx_tmp.exists(),
        "catalog.idx.tmp must survive while lock held"
      );
      assert!(
        man_tmp.exists(),
        "catalog.man.tmp must survive while lock held"
      );
      assert!(
        seg_tmp.exists(),
        "lsm_*.idx.tmp must survive while lock held"
      );
      assert!(
        vol_tmp.exists(),
        "vol_bind.bin.tmp must survive while lock held"
      );
      assert!(
        orphan_seg.exists(),
        "orphan lsm_*.idx must survive while lock held"
      );
      sleep(Duration::from_millis(2)).await;
    }

    lock_file.unlock()?;
    drop(lock_file);

    let mut reopened = None;
    for _ in 0..5000 {
      if let Poll::Ready(res) = open_fut.as_mut().poll(&mut cx) {
        reopened = Some(res?);
        break;
      }
      yield_now().await;
      sleep(Duration::from_millis(1)).await;
    }
    let reopened = reopened.ok_or("open timed out after external catalog.lock release")?;

    assert!(!idx_tmp.exists(), "stale catalog.idx.tmp must be removed");
    assert!(!man_tmp.exists(), "stale catalog.man.tmp must be removed");
    assert!(!seg_tmp.exists(), "stale lsm_*.idx.tmp must be removed");
    assert!(!vol_tmp.exists(), "stale vol_bind.bin.tmp must be removed");
    assert!(
      !orphan_seg.exists(),
      "orphan lsm_*.idx must be removed under solo lock"
    );
    assert_eq!(reopened.get(&k).await?.data, b"seed-payload");
    Ok(())
  }))
}

#[test]
fn r5l5_06_peek_gen_rejects_tampered_man_version_with_corrupt() -> TestResult {
  let dir = CleanDir(temp_root("peek-ver"));
  let cfg = DiskCfg {
    root: dir.0.clone(),
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  };

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let s1 = DiskObjStore::open(cfg.clone()).await?;
    let s2 = DiskObjStore::open(cfg.clone()).await?;
    let k = ObjKey::parse("r5l5_06/ver")?;
    s1.put(&k, b"v1", PutCond::if_absent()).await?;
    let _ = s1.checkpoint_catalog().await?;

    let man_path = dir.0.join(CATALOG_DIR).join("catalog.man");
    let mut man_raw = fs::read(&man_path)?;
    assert!(man_raw.len() >= 24);
    man_raw[4..6].copy_from_slice(&99_u16.to_le_bytes());
    let hcrc = crc32c(&man_raw[..20]);
    man_raw[20..24].copy_from_slice(&hcrc.to_le_bytes());
    fs::write(&man_path, &man_raw)?;

    let err = s2.catalog_entry(&k).await.err();
    assert!(
      matches!(
        err,
        Some(ObjErr::Corrupt {
          expected: 4,
          actual: 99,
        })
      ),
      "CatalogLsm::peek_gen must reject corrupt MAN_VERSION, got {err:?}"
    );
    Ok(())
  }))
}
