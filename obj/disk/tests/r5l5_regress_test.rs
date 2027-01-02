//! Regression tests for R5L5_03 and R5L5_06 (obj/disk).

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
  CATALOG_DIR, CATALOG_LOCK_FILE, DiskCfg, DiskObjStore, SyncPolicy, vol::RawBlockVol,
};
use anydb_spi_obj::{ChecksumAlg, ObjErr, ObjKey, ObjStore, PutCond, VolErr};
use crc32c_simd::crc32c;
use hio::{Runtime, time::sleep, yield_now};

type TestResult = Result<(), Box<dyn Error>>;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-r5l5-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[test]
fn r5l5_03_open_never_unlinks_tmp_files_before_catalog_lock_then_cleans_after_unlock() -> TestResult
{
  let dir = CleanDir(temp_root("r5l5-03-lock"));
  let cfg = DiskCfg {
    root: dir.0.clone(),
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  };

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open(cfg.clone()).await?;
    let k = ObjKey::parse("r5l5_03/init")?;
    store.put(&k, b"persisted", PutCond::if_absent()).await?;
    let _ = store.checkpoint_catalog().await?;
    drop(store);

    let cat_dir = dir.0.join(CATALOG_DIR);
    let man_tmp = cat_dir.join("catalog.man.tmp");
    let seg_tmp = cat_dir.join("lsm_000099.idx.tmp");
    let orphan_seg = cat_dir.join("lsm_000098.idx");
    fs::write(&man_tmp, b"in-flight-manifest-tmp")?;
    fs::write(&seg_tmp, b"in-flight-segment-tmp")?;
    fs::write(&orphan_seg, b"orphan-unreferenced-segment")?;

    // Hold exclusive catalog.lock externally while polling DiskObjStore::open.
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
        man_tmp.exists(),
        "catalog.man.tmp must never be unlinked before acquiring catalog.lock"
      );
      assert!(
        seg_tmp.exists(),
        "lsm_000099.idx.tmp must never be unlinked before acquiring catalog.lock"
      );
      sleep(Duration::from_millis(2)).await;
    }

    lock_file.unlock()?;
    drop(lock_file);

    let mut reopened_opt = None;
    for _ in 0..5000 {
      if let Poll::Ready(res) = open_fut.as_mut().poll(&mut cx) {
        reopened_opt = Some(res?);
        break;
      }
      yield_now().await;
      sleep(Duration::from_millis(1)).await;
    }
    let reopened = reopened_opt.ok_or("open timed out after external catalog.lock release")?;

    assert!(
      !man_tmp.exists(),
      "stale catalog.man.tmp must be cleaned under lock"
    );
    assert!(
      !seg_tmp.exists(),
      "stale lsm_*.idx.tmp must be cleaned under lock"
    );
    assert!(
      !orphan_seg.exists(),
      "orphan lsm_*.idx must be cleaned under solo lock"
    );
    assert_eq!(reopened.get(&k).await?.data, b"persisted");
    Ok(())
  }))
}

#[test]
fn r5l5_06_peek_gen_rejects_corrupt_manifest_version_and_strict_direct_checks() -> TestResult {
  let dir = CleanDir(temp_root("r5l5-06-man-ver"));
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
    let k = ObjKey::parse("r5l5_06/k1")?;
    s1.put(&k, b"v1", PutCond::if_absent()).await?;
    let _ = s1.checkpoint_catalog().await?;

    // Tamper MAN_VERSION bytes (4..6) in catalog.man; shared handle `s2` invokes
    // `CatalogLsm::peek_gen` during refresh and must fail with ObjErr::Corrupt.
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

    // Regular test image opens cleanly via RawBlockVol::open; if the backing tmpfs
    // rejects O_DIRECT, open_strict_direct must fail without silent fallback.
    let img_path = dir.0.join("regular_raw.img");
    let img_file = fs::File::create(&img_path)?;
    img_file.set_len(128 * 1024)?;
    drop(img_file);

    let vol = RawBlockVol::open(&img_path).await?;
    if !vol.is_direct_io() {
      let strict_err = RawBlockVol::open_strict_direct(&img_path).await.err();
      assert!(
        matches!(strict_err, Some(VolErr::Io(_))),
        "open_strict_direct must reject filesystems without O_DIRECT, got {strict_err:?}"
      );
    }
    Ok(())
  }))
}
