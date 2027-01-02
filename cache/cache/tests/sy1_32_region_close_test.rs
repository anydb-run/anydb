//! Regression tests for SY1_32 (`RegionCache::close_handles`, `HybridCache::close` fd release & error propagation, and `try_with_cfg` fail-fast).

use core::{cell::Cell, time::Duration};
use std::{io::Error as IoError, rc::Rc};

use hio_cache::{
  AlwaysAdmit, BlockKey, BlockKind, CacheBytes, CacheHint, DiskCacheErr, HybridCache, HybridCfg,
  HybridLoadErr, RecoverMode, RegionCache, RegionCfg, WritePolicy,
};
use hio_exec::Executor;
use hio_mock::{MockDriver, MockFile, MockWake};
use hio_trait::{
  Advise, BufResult, Cap, Clock, DirEntry, DriverCfg, FileStat, FsDriver, FsExtDriver, IoBuf,
  IoBufMut, IoDriver, IoError as HioIoError, IoResult, IoSliceRaw, IoVecBuf, IoVecBufMut, OpenOpt,
  PathOwned, PathView, SyncMode,
};

struct CloseTestDriver {
  inner: Rc<MockDriver>,
  fail_close: Rc<Cell<bool>>,
  close_cnt: Rc<Cell<usize>>,
}

impl CloseTestDriver {
  fn try_new() -> Result<Rc<Self>, String> {
    let (inner, _wake) =
      MockDriver::new(&DriverCfg::new()).map_err(|err| format!("mock driver: {err}"))?;
    Ok(Rc::new(Self {
      inner,
      fail_close: Rc::new(Cell::new(false)),
      close_cnt: Rc::new(Cell::new(0)),
    }))
  }
}

impl Clock for CloseTestDriver {
  fn now_ns(&self) -> u64 {
    self.inner.now_ns()
  }
}

impl IoDriver for CloseTestDriver {
  type Wake = MockWake;

  fn cap(&self) -> Cap {
    self.inner.cap()
  }

  fn flush_submit(&self) -> IoResult<usize> {
    self.inner.flush_submit()
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    self.inner.submit_wait(timeout)
  }

  fn local_wake(&self) -> Self::Wake {
    self.inner.local_wake()
  }
}

impl FsDriver for CloseTestDriver {
  type File = MockFile;

  async fn file_open(&self, path: PathView<'_>, opt: OpenOpt) -> IoResult<MockFile> {
    self.inner.file_open(path, opt).await
  }

  async fn file_read_at<B: IoBufMut>(
    &self,
    file: &MockFile,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    self.inner.file_read_at(file, buf, off).await
  }

  async fn file_write_at<B: IoBuf>(
    &self,
    file: &MockFile,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    self.inner.file_write_at(file, buf, off).await
  }

  async fn file_sync(&self, file: &MockFile, mode: SyncMode) -> IoResult<()> {
    self.inner.file_sync(file, mode).await
  }

  async fn file_set_len(&self, file: &MockFile, len: u64) -> IoResult<()> {
    self.inner.file_set_len(file, len).await
  }

  async fn file_alloc(&self, file: &MockFile, off: u64, len: u64) -> IoResult<()> {
    self.inner.file_alloc(file, off, len).await
  }

  async fn file_advise(&self, file: &MockFile, off: u64, len: u64, mode: Advise) -> IoResult<()> {
    self.inner.file_advise(file, off, len, mode).await
  }

  async fn file_stat(&self, file: &MockFile) -> IoResult<FileStat> {
    self.inner.file_stat(file).await
  }

  async fn file_close(&self, file: MockFile) -> IoResult<()> {
    self.close_cnt.set(self.close_cnt.get() + 1);
    let fail = self.fail_close.get();
    let res = self.inner.file_close(file).await;
    if fail {
      return Err(HioIoError::from(IoError::other("injected close error")));
    }
    res
  }

  fn file_drop(&self, file: MockFile) {
    self.inner.file_drop(file);
  }

  async fn fs_stat(&self, path: PathView<'_>) -> IoResult<FileStat> {
    self.inner.fs_stat(path).await
  }

  async fn fs_mkdir(&self, path: PathView<'_>) -> IoResult<()> {
    self.inner.fs_mkdir(path).await
  }

  async fn fs_mkdir_all(&self, path: PathView<'_>) -> IoResult<()> {
    self.inner.fs_mkdir_all(path).await
  }

  async fn fs_unlink(&self, path: PathView<'_>) -> IoResult<()> {
    self.inner.fs_unlink(path).await
  }

  async fn fs_rmdir(&self, path: PathView<'_>) -> IoResult<()> {
    self.inner.fs_rmdir(path).await
  }

  async fn fs_rename(&self, src: PathView<'_>, dst: PathView<'_>) -> IoResult<()> {
    self.inner.fs_rename(src, dst).await
  }

  async fn fs_sync_dir(&self, path: PathView<'_>) -> IoResult<()> {
    self.inner.fs_sync_dir(path).await
  }

  async fn fs_read_dir(&self, path: PathView<'_>) -> IoResult<Vec<DirEntry>> {
    self.inner.fs_read_dir(path).await
  }
}

impl FsExtDriver for CloseTestDriver {
  type RawHandle = u64;

  unsafe fn register_buf_li(&self, buf_li: &[IoSliceRaw]) -> IoResult<()> {
    // SAFETY: delegated directly to the underlying mock driver.
    unsafe { self.inner.register_buf_li(buf_li) }
  }

  unsafe fn unregister_buf_li(&self) -> IoResult<()> {
    // SAFETY: delegated directly to the underlying mock driver.
    unsafe { self.inner.unregister_buf_li() }
  }

  unsafe fn file_from_raw(&self, raw: Self::RawHandle) -> IoResult<MockFile> {
    // SAFETY: delegated directly to the underlying mock driver.
    unsafe { self.inner.file_from_raw(raw) }
  }

  async fn file_readv_at<B: IoVecBufMut>(
    &self,
    file: &MockFile,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    self.inner.file_readv_at(file, buf, off).await
  }

  async fn file_writev_at<B: IoVecBuf>(
    &self,
    file: &MockFile,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    self.inner.file_writev_at(file, buf, off).await
  }

  async fn file_try_lock_range(
    &self,
    file: &MockFile,
    off: u64,
    len: u64,
    exclusive: bool,
  ) -> IoResult<bool> {
    self
      .inner
      .file_try_lock_range(file, off, len, exclusive)
      .await
  }

  async fn file_unlock_range(&self, file: &MockFile, off: u64, len: u64) -> IoResult<()> {
    self.inner.file_unlock_range(file, off, len).await
  }

  async fn fs_read_link(&self, path: PathView<'_>) -> IoResult<PathOwned> {
    self.inner.fs_read_link(path).await
  }

  async fn fs_symlink(&self, src: PathView<'_>, dst: PathView<'_>) -> IoResult<()> {
    self.inner.fs_symlink(src, dst).await
  }

  async fn fs_hard_link(&self, src: PathView<'_>, dst: PathView<'_>) -> IoResult<()> {
    self.inner.fs_hard_link(src, dst).await
  }

  async fn fs_set_time(
    &self,
    path: PathView<'_>,
    atime_ns: Option<i64>,
    mtime_ns: Option<i64>,
  ) -> IoResult<()> {
    self.inner.fs_set_time(path, atime_ns, mtime_ns).await
  }
}

async fn seed_all_regions(disk: &RegionCache<CloseTestDriver>) -> Result<(), String> {
  // Each framed write spans five sectors, leaving two for a final small block.
  let payload = vec![0x5A_u8; 4 * hio_buf::io_align()];
  for idx in 0_u64..4 {
    let pre = BlockKey {
      shard_id: 1,
      obj_id: idx + 1,
      block_off: 0,
      block_len: payload.len() as u32,
      block_kind: BlockKind::Data,
    };
    disk
      .put(&pre.encode(), &payload)
      .await
      .map_err(|e| format!("seed region {idx}: {e}"))?;
  }
  assert_eq!(disk.open_handle_cnt(), 4);
  Ok(())
}

#[test]
fn sy1_32_hybrid_close_releases_all_region_handles_idempotently_and_reopens_strict()
-> Result<(), String> {
  let driver = CloseTestDriver::try_new()?;
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async {
    let cfg = RegionCfg::new("/sy1_32_region_close", 4, 8 * hio_buf::io_align() as u64)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::Strict);
    let disk = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .map_err(|e| format!("open disk: {e}"))?;
    seed_all_regions(&disk).await?;

    let cache = HybridCache::try_with_cfg(
      HybridCfg::new(4096).with_write_policy(WritePolicy::WriteThrough),
      disk,
      AlwaysAdmit,
    )
    .map_err(|e| format!("try_with_cfg: {e}"))?;

    // Hold a second clone (mirroring ShardMgr + shutdown owner sharing HybridCache).
    let cache_clone = cache.clone();
    let k = BlockKey {
      shard_id: 1,
      obj_id: 7,
      block_off: 0,
      block_len: 4096,
      block_kind: BlockKind::Data,
    };
    let _ = cache
      .get_or_load_with(k, CacheHint::Normal, || async {
        Ok::<_, HybridLoadErr>(CacheBytes::Slice(Rc::<[u8]>::from(vec![0x7B_u8; 4096])))
      })
      .await
      .map_err(|e| format!("load: {e:?}"))?;

    cache.close().await.map_err(|e| format!("close: {e}"))?;
    assert_eq!(cache_clone.disk().open_handle_cnt(), 0);
    // 4 `.acix.tmp` tail-index seals + 4 `.acache` region closes.
    assert_eq!(driver.close_cnt.get(), 8);

    // Calling close / close_handles again is idempotent and issues zero extra closes.
    cache_clone
      .close()
      .await
      .map_err(|e| format!("second close: {e}"))?;
    cache_clone
      .disk()
      .close_handles()
      .await
      .map_err(|e| format!("close_handles idempotent: {e}"))?;
    assert_eq!(driver.close_cnt.get(), 8);
    drop(cache_clone);
    drop(cache);

    // Strict reopen must succeed with zero dirty tail and intact data.
    let reopened = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .map_err(|e| format!("strict reopen: {e}"))?;
    assert_eq!(reopened.len(), 5);
    let got = reopened
      .get_rc_checked(&k.encode())
      .await
      .map_err(|e| format!("read reopened: {e}"))?
      .ok_or_else(|| String::from("missing cached entry after strict close"))?;
    assert_eq!(got.as_ref(), vec![0x7B_u8; 4096].as_slice());
    reopened
      .close()
      .await
      .map_err(|e| format!("close reopened: {e}"))?;
    Ok::<(), String>(())
  }))
}

#[test]
fn sy1_32_close_handles_propagates_close_error_and_releases_all_remaining_files()
-> Result<(), String> {
  let driver = CloseTestDriver::try_new()?;
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(hio_exec::cold_pin(|| async {
    let cfg = RegionCfg::new("/sy1_32_close_err", 4, 8 * hio_buf::io_align() as u64)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_recover_mode(RecoverMode::None);
    let disk = RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .map_err(|e| format!("open disk: {e}"))?;
    seed_all_regions(&disk).await?;

    let cache = HybridCache::try_with_cfg(HybridCfg::new(4096), disk, AlwaysAdmit)
      .map_err(|e| format!("try_with_cfg: {e}"))?;

    driver.fail_close.set(true);
    let err = cache
      .close()
      .await
      .err()
      .ok_or_else(|| String::from("close must propagate file close error"))?;
    assert!(matches!(err, DiskCacheErr::Io(_)));
    assert_eq!(driver.close_cnt.get(), 4);
    assert_eq!(cache.disk().open_handle_cnt(), 0);
    Ok::<(), String>(())
  }))
}

#[test]
fn sy1_32_try_with_cfg_outside_executor_fails_fast() -> Result<(), String> {
  let driver = CloseTestDriver::try_new()?;
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let disk = exec.block_on(hio_exec::cold_pin(|| async {
    let cfg = RegionCfg::new("/sy1_32_no_exec", 2, 8 * hio_buf::io_align() as u64)
      .with_direct(false)
      .with_recover_mode(RecoverMode::None);
    RegionCache::open(Rc::clone(&driver), cfg)
      .await
      .map_err(|e| format!("open: {e}"))
  }))?;

  let err = HybridCache::try_with_cfg(HybridCfg::new(4096), disk, AlwaysAdmit)
    .err()
    .ok_or_else(|| String::from("try_with_cfg outside executor must fail fast"))?;
  assert!(err.to_string().contains("executor"));
  Ok(())
}
