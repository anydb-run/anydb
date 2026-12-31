//! Regression tests for single-pass aligned raw empty-image verification and cooperative cancellation.

use core::error::Error;
use std::{
  cell::Cell,
  env::temp_dir,
  fs::{self, File},
  io::{Seek, SeekFrom, Write},
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{DiskCfg, DiskObjStore, PreparedRawVolumes, seg_proto::SUPERBLOCK_GUARD_SIZE};
use anydb_spi_obj::ObjErr;
use hio::Runtime;

type TestResult = Result<(), Box<dyn Error>>;

const IMG_BYTES: u64 = 20 * 1024 * 1024;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-raw-scan-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[test]
fn raw_group_and_open_raw_scan_empty_image_once_with_zero_pool_misses() -> TestResult {
  let dir = CleanDir(temp_root("once-reuse"));
  fs::create_dir_all(&dir.0)?;

  let img_a = dir.0.join("a.img");
  let img_b = dir.0.join("b.img");
  File::create(&img_a)?.set_len(IMG_BYTES)?;
  File::create(&img_b)?.set_len(IMG_BYTES)?;
  let pair = [(dir.0.join("a"), img_a), (dir.0.join("b"), img_b)];

  let single_root = dir.0.join("single");
  let single_img = dir.0.join("single.img");
  File::create(&single_img)?.set_len(IMG_BYTES)?;

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let targets = pair
      .iter()
      .map(|(root, img)| (DiskCfg::new(root), img.clone()));
    let prepared = PreparedRawVolumes::prepare(targets).await?;
    for (root, _) in &pair {
      assert!(!root.exists());
    }

    let stores = prepared.open().await?;
    assert_eq!(stores.len(), 2);
    for store in &stores {
      assert!(store.formatted_here());
      let raw = store.vol().as_raw().ok_or("expected RawBlockVol")?;
      let stats = raw.io_stats();
      assert_eq!(stats.pool_miss_alloc_cnt, 0);
      assert!(stats.read_aligned_cnt >= 20);
      assert!(stats.read_bytes >= IMG_BYTES);
      assert!(stats.read_bytes <= IMG_BYTES + 2 * SUPERBLOCK_GUARD_SIZE as u64);
    }
    drop(stores);

    let single = DiskObjStore::open_raw(DiskCfg::new(&single_root), &single_img).await?;
    assert!(single.formatted_here());
    let single_stats = single
      .vol()
      .as_raw()
      .ok_or("expected RawBlockVol")?
      .io_stats();
    assert_eq!(single_stats.pool_miss_alloc_cnt, 0);
    assert!(single_stats.read_aligned_cnt >= 20);
    assert!(single_stats.read_bytes >= IMG_BYTES);
    assert!(single_stats.read_bytes <= IMG_BYTES + 2 * SUPERBLOCK_GUARD_SIZE as u64);
    Ok(())
  }))
}

#[test]
fn raw_group_rejects_foreign_header_in_prepare_and_nonzero_tail_in_open() -> TestResult {
  let dir = CleanDir(temp_root("guard-safety"));
  fs::create_dir_all(&dir.0)?;

  let img_a = dir.0.join("a.img");
  let img_b = dir.0.join("b.img");
  let root_a = dir.0.join("meta-a");
  let root_b = dir.0.join("meta-b");
  File::create(&img_a)?.set_len(IMG_BYTES)?;
  File::create(&img_b)?.set_len(IMG_BYTES)?;

  // Foreign signature inside the 512 KiB guard window must fail during `prepare`.
  {
    let mut f = File::options().write(true).open(&img_b)?;
    f.write_all(b"XFSB")?;
  }
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let targets = [
      (DiskCfg::new(&root_a), img_a.clone()),
      (DiskCfg::new(&root_b), img_b.clone()),
    ];
    let res = PreparedRawVolumes::prepare(targets).await;
    assert!(matches!(res, Err(ObjErr::Backend(_))));
    assert!(!root_a.exists());
    assert!(!root_b.exists());

    // Clear the header signature and plant a non-zero byte deep inside volume B.
    {
      let mut f = File::options().write(true).open(&img_b)?;
      f.write_all(&[0; 4])?;
      f.seek(SeekFrom::Start(12 * 1024 * 1024 + 123))?;
      f.write_all(&[0x5A])?;
    }
    let targets = [
      (DiskCfg::new(&root_a), img_a.clone()),
      (DiskCfg::new(&root_b), img_b.clone()),
    ];
    let prepared = PreparedRawVolumes::prepare(targets).await?;
    let err = prepared.open().await.err();
    assert!(matches!(
      err,
      Some(ObjErr::Backend(msg)) if msg.as_ref() == "nonzero raw image data at byte 12583035"
    ));
    assert!(!root_a.exists());
    assert!(!root_b.exists());
    assert!(fs::read(&img_a)?.iter().all(|&b| b == 0));
    Ok(())
  }))
}

#[test]
fn raw_group_open_if_running_cancels_mid_scan_without_writing() -> TestResult {
  let dir = CleanDir(temp_root("mid-cancel"));
  fs::create_dir_all(&dir.0)?;

  let img_a = dir.0.join("a.img");
  let img_b = dir.0.join("b.img");
  let root_a = dir.0.join("meta-a");
  let root_b = dir.0.join("meta-b");
  File::create(&img_a)?.set_len(IMG_BYTES)?;
  File::create(&img_b)?.set_len(IMG_BYTES)?;

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let targets = [
      (DiskCfg::new(&root_a), img_a.clone()),
      (DiskCfg::new(&root_b), img_b.clone()),
    ];
    let prepared = PreparedRawVolumes::prepare(targets).await?;
    let polls = Cell::new(0_usize);
    let res = prepared
      .open_if_running(|| {
        let next = polls.get() + 1;
        polls.set(next);
        next >= 5
      })
      .await;
    assert!(matches!(res, Err(ObjErr::Cancelled)));
    // Must stop on the 5th poll instead of scanning all 40 MiB across both images.
    assert_eq!(polls.get(), 5);
    assert!(!root_a.exists());
    assert!(!root_b.exists());
    assert!(fs::read(&img_a)?.iter().all(|&b| b == 0));
    assert!(fs::read(&img_b)?.iter().all(|&b| b == 0));
    Ok(())
  }))
}
