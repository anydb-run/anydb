//! Focused regression tests for fail-closed config/handle validation, error surfacing,
//! and hot read buffer reuse in `anydb_obj_disk`.

use core::{cell::Cell, error::Error};
#[cfg(unix)]
use std::io::{Read, Seek, SeekFrom};
use std::{
  env::temp_dir,
  fs,
  io::Error as StdIoError,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemVolStore;
#[cfg(unix)]
use anydb_obj_disk::vol::DEFAULT_FD_CACHE_CAP;
use anydb_obj_disk::{
  DirCacheMode, DiskCfg, DiskObjStore, SyncPolicy, WitnessFile, WitnessFs, WitnessIoFuture,
  seg_proto::SUPERBLOCK_GUARD_SIZE,
  swap_witness_fs,
  vol::{DirSegVol, RawBlockVol},
};
#[cfg(unix)]
use anydb_spi_obj::PinnedClone;
use anydb_spi_obj::{
  ChecksumAlg, CodecKind, ObjErr, ObjKey, ObjStore, PutCond, RangeSpec, UnsupportedPinned, VolErr,
  VolKind, VolResult, VolStore,
};
use hio::{Runtime, time::sleep};

type TestResult = Result<(), Box<dyn Error>>;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-fail-closed-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

struct WitnessFsGuard(Option<Rc<dyn WitnessFs>>);

impl WitnessFsGuard {
  fn install<F: WitnessFs>(fs: Rc<F>) -> Self {
    let fs: Rc<dyn WitnessFs> = fs;
    Self(swap_witness_fs(Some(fs)))
  }
}

impl Drop for WitnessFsGuard {
  fn drop(&mut self) {
    let _ = swap_witness_fs(self.0.take());
  }
}

struct MissingDstWitnessFs {
  skip_remaining: Cell<usize>,
}

impl MissingDstWitnessFs {
  fn new(skip_calls: usize) -> Self {
    Self {
      skip_remaining: Cell::new(skip_calls),
    }
  }
}

impl WitnessFs for MissingDstWitnessFs {
  fn write_and_sync<'a>(
    &'a self,
    file: &'a WitnessFile,
    bytes: Vec<u8>,
    sync_policy: SyncPolicy,
  ) -> WitnessIoFuture<'a> {
    Box::pin(async move {
      let (res, _) = file.write_all_at(bytes, 0).await;
      res.map_err(|err| ObjErr::Io(Box::new(StdIoError::from(err))))?;
      match sync_policy {
        SyncPolicy::Buffered => Ok(()),
        SyncPolicy::SyncData => file
          .sync_data()
          .await
          .map_err(|err| ObjErr::Io(Box::new(StdIoError::from(err)))),
        SyncPolicy::SyncAll => file
          .sync_all()
          .await
          .map_err(|err| ObjErr::Io(Box::new(StdIoError::from(err)))),
      }
    })
  }

  fn write_atomic<'a>(
    &'a self,
    dst_path: &'a Path,
    _tmp_name: &'a str,
    bytes: Vec<u8>,
    _sync_policy: SyncPolicy,
  ) -> WitnessIoFuture<'a> {
    let skip = self.skip_remaining.get();
    if skip > 0 {
      self.skip_remaining.set(skip - 1);
      // Skip creating dst_path so reopen in write_witness_slot fails with NotFound.
      return Box::pin(async { Ok(()) });
    }
    let res = fs::write(dst_path, &bytes).map_err(|err| ObjErr::Io(Box::new(err)));
    Box::pin(async move { res })
  }
}

#[derive(Clone)]
struct FailDiscardVol {
  inner: MemVolStore,
}

impl VolStore for FailDiscardVol {
  type PinnedFile = UnsupportedPinned;

  async fn read_at(&self, offset: u64, buf: &mut [u8]) -> VolResult<usize> {
    self.inner.read_at(offset, buf).await
  }

  async fn write_at(&self, offset: u64, data: &[u8]) -> VolResult<usize> {
    self.inner.write_at(offset, data).await
  }

  async fn flush(&self) -> VolResult<()> {
    self.inner.flush().await
  }

  async fn discard(&self, _offset: u64, _len: u64) -> VolResult<()> {
    Err(VolErr::Io(Box::new(StdIoError::other(
      "injected discard failure",
    ))))
  }

  fn capacity_byte(&self) -> u64 {
    self.inner.capacity_byte()
  }

  async fn refresh_capacity(&self) -> VolResult<u64> {
    self.inner.refresh_capacity().await
  }

  fn align_byte(&self) -> u32 {
    self.inner.align_byte()
  }

  fn vol_kind(&self) -> VolKind {
    self.inner.vol_kind()
  }
}

#[test]
fn dir_seg_vol_rejects_zero_and_non_power_of_two_align() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    for (tag, align) in [("zero", 0_u32), ("non-pow2", 3000_u32)] {
      let dir = CleanDir(temp_root(tag));
      let err = DirSegVol::open(&dir.0, align, 64 * 1024, 128 * 1024)
        .await
        .err();
      assert!(
        matches!(
          err,
          Some(VolErr::Unaligned { offset, align: got })
            if offset == u64::from(align) && got == align
        ),
        "expected VolErr::Unaligned for align={align}, got {err:?}"
      );
      assert!(!dir.0.exists());

      let err_buf = DirSegVol::open_with_cache_mode(
        &dir.0,
        align,
        64 * 1024,
        128 * 1024,
        DirCacheMode::Buffered,
      )
      .await
      .err();
      assert!(matches!(err_buf, Some(VolErr::Unaligned { .. })));
    }
    Ok(())
  }))
}

#[test]
fn disk_cfg_zero_block_byte_fails_closed() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("zero-block-byte"));
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 0,
      sync_policy: SyncPolicy::Buffered,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let err = DiskObjStore::open(cfg.clone()).await.err();
    assert!(
      matches!(err, Some(ObjErr::InvalidArg(_))),
      "expected InvalidArg for block_byte=0, got {err:?}"
    );
    assert!(!dir.0.join("segments").exists());
    assert!(!dir.0.join("catalog").exists());

    let seg_bytes = 64 * 1024_u64;
    let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 4 * seg_bytes, 4096)?;
    let vol_err = DiskObjStore::open_with_vol_and_seg(cfg, mem, seg_bytes)
      .await
      .err();
    assert!(matches!(vol_err, Some(ObjErr::InvalidArg(_))));
    Ok(())
  }))
}

#[test]
fn raw_block_vol_open_strict_direct_rejects_undersized_image() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("strict-undersized"));
    fs::create_dir_all(&dir.0)?;
    let img = dir.0.join("tiny_8k.img");
    let f = fs::File::create(&img)?;
    f.set_len(8 * 1024)?;
    drop(f);

    let err = RawBlockVol::open_strict_direct(&img).await.err();
    assert!(
      matches!(
        err,
        Some(VolErr::OutOfBounds { .. } | VolErr::Io(_) | VolErr::Unsupported(_))
      ),
      "open_strict_direct must fail closed on undersized/non-direct file, got {err:?}"
    );
    Ok(())
  }))
}

#[cfg(unix)]
#[test]
fn pinned_seg_file_clone_pinned_never_reopens_replaced_path() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("pinned-fd-only"));
    let seg_bytes = 64 * 1024_u64;
    let vol = DirSegVol::open(&dir.0, 4096, seg_bytes, seg_bytes * 2).await?;
    let orig = vec![b'A'; 4096];
    vol.write_at(0, &orig).await?;
    vol.flush().await?;

    let (pinned, off) = <DirSegVol as VolStore>::resolve_pinned_file_span(&vol, 0, 4096)
      .await?
      .ok_or("expected pinned span for segment 0")?;
    assert_eq!(off, 0);

    // Replace seg_000000.dat on disk with a different file at the same path.
    let seg_path = dir.0.join("seg_000000.dat");
    fs::remove_file(&seg_path)?;
    fs::write(&seg_path, vec![b'B'; 4096])?;

    let PinnedClone::Duplicated(mut dup) = pinned.clone_pinned() else {
      return Err("expected duplicated pinned file handle".into());
    };
    dup.seek(SeekFrom::Start(0))?;
    let mut got = vec![0_u8; 4096];
    dup.read_exact(&mut got)?;
    assert_eq!(got, orig);

    // Also confirm FD eviction closes cleanly on healthy segments.
    let max_idx = (DEFAULT_FD_CACHE_CAP as u64) + 4;
    for idx in 1..=max_idx {
      let extra_path = dir.0.join(format!("seg_{idx:06}.dat"));
      let f = fs::File::create(extra_path)?;
      f.set_len(seg_bytes)?;
    }
    vol.refresh_capacity().await?;
    let mut probe = vec![0_u8; 4096];
    for idx in 1..=max_idx {
      vol.read_at(idx * seg_bytes, &mut probe).await?;
    }
    Ok(())
  }))
}

#[test]
fn witness_reopen_failure_propagates_instead_of_setting_synced() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("witness-reopen-err"));
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 4096,
      sync_policy: SyncPolicy::SyncData,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let store = DiskObjStore::open(cfg).await?;
    let _guard = WitnessFsGuard::install(Rc::new(MissingDstWitnessFs::new(1)));
    let key = ObjKey::parse("witness/reopen-fail")?;
    let err = store
      .put(&key, b"payload", PutCond::if_absent())
      .await
      .err();
    // Sync-group batch commits stringify commit errors into ObjErr::Backend(msg).
    assert!(
      matches!(
        err,
        Some(ObjErr::Backend(ref msg)) if msg.contains("object not found")
      ),
      "expected NotFound propagated from missing witness reopen, got {err:?}"
    );
    assert!(matches!(
      store.get(&key).await.err(),
      Some(ObjErr::NotFound)
    ));

    // Double failure (initial publish + rollback publish) must fail closed and invalidate handle.
    let dir2 = CleanDir(temp_root("witness-reopen-double-err"));
    let cfg2 = DiskCfg {
      root: dir2.0.clone(),
      block_byte: 4096,
      sync_policy: SyncPolicy::SyncData,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let store2 = DiskObjStore::open(cfg2).await?;
    let _guard2 = WitnessFsGuard::install(Rc::new(MissingDstWitnessFs::new(2)));
    let err2 = store2
      .put(&key, b"payload", PutCond::if_absent())
      .await
      .err();
    assert!(
      matches!(
        err2,
        Some(ObjErr::Backend(ref msg)) if msg.contains("wal rollback failed after")
      ),
      "expected Backend rollback error on double witness reopen failure, got {err2:?}"
    );
    let follow_err = store2
      .put(&key, b"payload", PutCond::if_absent())
      .await
      .err();
    assert!(
      matches!(
        follow_err,
        Some(ObjErr::Backend(ref msg)) if msg.contains("invalidated")
      ),
      "expected invalidated handle error after failed witness reconcile, got {follow_err:?}"
    );
    Ok(())
  }))
}

#[test]
fn bg_reclaim_loop_records_error_instead_of_swallowing() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("bg-reclaim-err"));
    let seg_bytes = 64 * 1024_u64;
    let cap = SUPERBLOCK_GUARD_SIZE as u64 + 8 * seg_bytes;
    let mem = MemVolStore::new(cap, 4096)?;
    let vol = FailDiscardVol { inner: mem };
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 4096,
      sync_policy: SyncPolicy::Buffered,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let store = Rc::new(DiskObjStore::open_with_vol_and_seg(cfg, vol, seg_bytes).await?);
    assert!(store.enable_bg_reclaimer());

    let key = ObjKey::parse("bg/err-key")?;
    for round in 0..6_u8 {
      let payload = vec![0x30 + round; 1024];
      store
        .put(
          &key,
          &payload,
          PutCond::overwrite().with_codec(CodecKind::Raw),
        )
        .await?;
      let _ = store.seal_active_segment().await?;
    }

    for _ in 0..200_usize {
      if store.bg_reclaim_err_count() > 0 {
        break;
      }
      sleep(Duration::from_millis(5)).await;
    }

    assert!(
      store.bg_reclaim_err_count() >= 1,
      "expected background reclaim failure to be recorded"
    );
    assert_eq!(store.bg_reclaim_runs(), 0);
    assert!(
      store
        .bg_reclaim_last_err()
        .is_some_and(|msg| msg.contains("injected discard failure"))
    );
    assert_eq!(store.bg_compact_err_count(), 0);
    assert!(store.bg_compact_last_err().is_none());
    Ok(())
  }))
}

#[test]
fn raw_full_get_and_bitrot_range_read_preserve_exact_bytes() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let dir = CleanDir(temp_root("read-alloc-cut"));
    let seg_bytes = 2 * 1024 * 1024_u64;
    let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 4 * seg_bytes, 4096)?;
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 4096,
      sync_policy: SyncPolicy::Buffered,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let store = DiskObjStore::open_with_vol_and_seg(cfg, mem, seg_bytes).await?;

    let k_large = ObjKey::parse("read/large-raw")?;
    let large: Vec<u8> = (0..(300 * 1024_usize))
      .map(|i| ((i * 41 + 3) & 0xff) as u8)
      .collect();
    store
      .put(
        &k_large,
        &large,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;

    let k_small = ObjKey::parse("read/small-raw")?;
    let small: Vec<u8> = (0..128_usize).map(|i| (i ^ 0x5A) as u8).collect();
    store
      .put(
        &k_small,
        &small,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;

    let k_med = ObjKey::parse("read/med-raw")?;
    let med: Vec<u8> = (0..(16 * 1024_usize))
      .map(|i| ((i * 17 + 9) & 0xff) as u8)
      .collect();
    store
      .put(
        &k_med,
        &med,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;

    // Full Raw gets across large -> small -> medium -> small exercise scratch retention.
    assert_eq!(store.get(&k_large).await?.data, large);
    assert_eq!(store.get(&k_small).await?.data, small);
    assert_eq!(store.get(&k_med).await?.data, med);
    assert_eq!(store.get(&k_small).await?.data, small);

    // Whole-block, cross-block, and unaligned bitrot range_reads on large Raw object.
    for (off, len) in [
      (0_usize, 128 * 1024_usize),
      (128 * 1024, 128 * 1024),
      (64 * 1024, 128 * 1024),
      (128 * 1024 + 7, 500),
      (256 * 1024, large.len() - 256 * 1024),
    ] {
      let got = store
        .range_read(
          &k_large,
          RangeSpec {
            off: off as u64,
            len: len as u32,
          },
        )
        .await?;
      assert_eq!(got, large[off..off + len]);
    }
    Ok(())
  }))
}
