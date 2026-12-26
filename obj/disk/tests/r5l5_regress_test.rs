//! Regression tests for R5L5_01, R5L5_03, and R5L5_06 (obj/disk).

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

use anydb_mock_obj::MemVolStore;
use anydb_obj_disk::{
  CATALOG_DIR, CATALOG_LOCK_FILE, DiskCfg, DiskObjStore, SyncPolicy,
  seg_proto::{
    SHRINK_STATE_EVACUATING, SHRINK_STATE_NONE, SUPERBLOCK_GUARD_SIZE, SUPERBLOCK_SLOT_OFFSETS,
    Superblock,
  },
  vol::RawBlockVol,
};
use anydb_spi_obj::{ChecksumAlg, CodecKind, ObjErr, ObjKey, ObjStore, PutCond, VolErr, VolStore};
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

async fn read_quorum_sb(mem: &MemVolStore) -> Result<Superblock, Box<dyn Error>> {
  let mut buf = vec![0_u8; 4096];
  for &off in &SUPERBLOCK_SLOT_OFFSETS {
    mem.read_at(off, &mut buf).await?;
    if let Ok(sb) = Superblock::decode(&buf) {
      return Ok(sb);
    }
  }
  Err("no valid superblock found".into())
}

#[test]
fn r5l5_01_shrink_insufficient_head_space_leaves_superblock_none_and_reopenable() -> TestResult {
  let dir = CleanDir(temp_root("r5l5-01-preflight"));
  let seg_bytes = 64 * 1024_u64;
  let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 6 * seg_bytes, 4096)?;
  let cfg = DiskCfg {
    root: dir.0.clone(),
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  };

  let rt = Runtime::new()?;
  rt.block_on(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), mem.clone(), seg_bytes).await?;

    let raw_cond = PutCond {
      codec: CodecKind::Raw,
      ..PutCond::if_absent()
    };

    // Seg 0 has 1 large raw object (~55 KiB); Seg 1 is empty; Seg 2 and Seg 3 each hold 45 KiB.
    // Shrinking to 2 head segments leaves only Seg 1 free (64 KiB), which fits the first
    // 45 KiB tail object but cannot fit both (90 KiB total).
    let k0 = ObjKey::parse("r5l5_01/head")?;
    let v0 = vec![0x11_u8; 55 * 1024];
    store.put(&k0, &v0, raw_cond.clone()).await?;
    store.seal_active_segment().await?; // active = seg 1 (empty)
    store.seal_active_segment().await?; // active = seg 2

    let k2 = ObjKey::parse("r5l5_01/tail2")?;
    let v2 = vec![0x22_u8; 45 * 1024];
    store.put(&k2, &v2, raw_cond.clone()).await?;
    store.seal_active_segment().await?; // active = seg 3

    let k3 = ObjKey::parse("r5l5_01/tail3")?;
    let v3 = vec![0x33_u8; 45 * 1024];
    store.put(&k3, &v3, raw_cond).await?;

    let target = SUPERBLOCK_GUARD_SIZE as u64 + 2 * seg_bytes;
    let err = store.shrink_to_generic(target).await.err();
    assert!(
      matches!(err, Some(ObjErr::Backend(_))),
      "infeasible shrink_to must fail with Backend error, got {err:?}"
    );
    drop(store);

    // Every superblock slot must still record SHRINK_STATE_NONE.
    let mut buf = vec![0_u8; 4096];
    for &off in &SUPERBLOCK_SLOT_OFFSETS {
      mem.read_at(off, &mut buf).await?;
      let sb = Superblock::decode(&buf)?;
      assert_eq!(sb.shrink_state.get(), SHRINK_STATE_NONE);
      assert_eq!(sb.shrink_target_seg.get(), u64::MAX);
    }

    // Reopen succeeds and all objects remain readable.
    let reopened = DiskObjStore::open_with_vol_and_seg(cfg, mem, seg_bytes).await?;
    assert_eq!(reopened.get(&k0).await?.data, v0);
    assert_eq!(reopened.get(&k2).await?.data, v2);
    assert_eq!(reopened.get(&k3).await?.data, v3);
    Ok(())
  })
}

#[test]
fn r5l5_01_crash_injected_infeasible_evacuating_superblock_recovers_on_open() -> TestResult {
  let dir = CleanDir(temp_root("r5l5-01-crash-sb"));
  let seg_bytes = 64 * 1024_u64;
  let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 6 * seg_bytes, 4096)?;
  let cfg = DiskCfg {
    root: dir.0.clone(),
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  };

  let rt = Runtime::new()?;
  rt.block_on(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), mem.clone(), seg_bytes).await?;
    let raw_cond = PutCond {
      codec: CodecKind::Raw,
      ..PutCond::if_absent()
    };
    let k0 = ObjKey::parse("r5l5_01/c0")?;
    let v0 = vec![0xA1_u8; 55 * 1024];
    store.put(&k0, &v0, raw_cond.clone()).await?;
    store.seal_active_segment().await?;
    store.seal_active_segment().await?;
    let k2 = ObjKey::parse("r5l5_01/c2")?;
    let v2 = vec![0xB2_u8; 45 * 1024];
    store.put(&k2, &v2, raw_cond.clone()).await?;
    store.seal_active_segment().await?;
    let k3 = ObjKey::parse("r5l5_01/c3")?;
    let v3 = vec![0xC3_u8; 45 * 1024];
    store.put(&k3, &v3, raw_cond).await?;
    drop(store);

    // Inject SHRINK_STATE_EVACUATING with target_seg = 2 (infeasible for 90 KiB tail).
    let mut sb = read_quorum_sb(&mem).await?;
    sb.seq.set(sb.seq.get() + 1);
    sb.parent_checksum = sb.checksum;
    sb.shrink_state.set(SHRINK_STATE_EVACUATING);
    sb.shrink_target_seg.set(2);
    let mut page = [0_u8; 4096];
    for (idx, &off) in SUPERBLOCK_SLOT_OFFSETS.iter().enumerate() {
      let raw = sb.to_bytes_for_copy(idx as u16);
      page[..256].copy_from_slice(&raw);
      mem.write_at(off, &page).await?;
    }

    // Reopen must roll back the uncommitted evacuating state instead of bricking the store.
    let reopened = DiskObjStore::open_with_vol_and_seg(cfg, mem.clone(), seg_bytes).await?;
    let recovered_sb = read_quorum_sb(&mem).await?;
    assert_eq!(recovered_sb.shrink_state.get(), SHRINK_STATE_NONE);
    assert_eq!(recovered_sb.shrink_target_seg.get(), u64::MAX);
    assert_eq!(
      recovered_sb.vol_bytes.get(),
      SUPERBLOCK_GUARD_SIZE as u64 + 6 * seg_bytes
    );
    assert_eq!(reopened.get(&k0).await?.data, v0);
    assert_eq!(reopened.get(&k2).await?.data, v2);
    assert_eq!(reopened.get(&k3).await?.data, v3);
    Ok(())
  })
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
  rt.block_on(async {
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
  })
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
  rt.block_on(async {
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
    fs::write(&man_path, &man_raw)?;

    let err = s2.catalog_entry(&k).await.err();
    assert!(
      matches!(
        err,
        Some(ObjErr::Corrupt {
          expected: 2,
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
  })
}
