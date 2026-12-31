use core::{cell::Cell, fmt::Display, time::Duration};
use std::{
  io::{Error as IoError, ErrorKind as IoErrorKind},
  path::Path,
  rc::Rc,
  thread::Builder,
};

use hio_cache::{DiskCacheErr, RecoverMode, RegionCache, RegionCfg};
use hio_exec::Executor;
use hio_fs::{FixedBufPool, OpenOpt};
use hio_mock::{MockDriver, MockFile, MockWake};
use hio_trait::{
  Advise, BufResult, Cap, Clock, DirEntry, DriverCfg, FileStat, FsDriver, FsExtDriver, IoBuf,
  IoBufMut, IoDriver, IoError as HioIoError, IoResult, IoSliceRaw, IoVecBuf, IoVecBufMut,
  OpenOpt as DriverOpenOpt, PathOwned, PathView, SyncMode,
};

const MAX_REG_SLOTS: usize = 64;

pub(super) type BytePair<'a> = (&'a [u8], &'a [u8]);

pub(super) fn test_fail<T>(msg: impl Display) -> Result<T, String> {
  Err(msg.to_string())
}

pub(super) fn open_outcome(res: Result<RegionCache<IoTestDriver>, DiskCacheErr>) -> String {
  match res {
    Ok(_) => String::from("Ok(RegionCache)"),
    Err(err) => format!("Err({err:?})"),
  }
}

pub(super) struct IoTestDriver {
  inner: Rc<MockDriver>,
  registered: Cell<bool>,
  pub(super) read_cnt: Cell<usize>,
  pub(super) write_cnt: Cell<usize>,
  fail_read_on_call: Cell<usize>,
  fail_write_on_call: Cell<usize>,
  pub(super) fail_rename: Cell<bool>,
}

impl IoTestDriver {
  pub(super) fn try_new() -> Result<Rc<Self>, String> {
    let (inner, _wake) =
      MockDriver::new(&DriverCfg::new()).map_err(|e| format!("mock driver: {e}"))?;
    Ok(Rc::new(Self {
      inner,
      registered: Cell::new(false),
      read_cnt: Cell::new(0),
      write_cnt: Cell::new(0),
      fail_read_on_call: Cell::new(0),
      fail_write_on_call: Cell::new(0),
      fail_rename: Cell::new(false),
    }))
  }

  pub(super) fn arm_read_fail_at(&self, call_idx: usize) {
    self.read_cnt.set(0);
    self.fail_read_on_call.set(call_idx);
  }

  pub(super) fn arm_write_fail_at(&self, call_idx: usize) {
    self.write_cnt.set(0);
    self.fail_write_on_call.set(call_idx);
  }
}

impl Clock for IoTestDriver {
  fn now_ns(&self) -> u64 {
    self.inner.now_ns()
  }
}

impl IoDriver for IoTestDriver {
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

impl FsDriver for IoTestDriver {
  type File = MockFile;

  async fn file_open(&self, path: PathView<'_>, opt: DriverOpenOpt) -> IoResult<MockFile> {
    self.inner.file_open(path, opt).await
  }

  async fn file_read_at<B: IoBufMut>(
    &self,
    file: &MockFile,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    let idx = self.read_cnt.get() + 1;
    self.read_cnt.set(idx);
    if self.fail_read_on_call.get() == idx {
      self.fail_read_on_call.set(0);
      return (
        Err(HioIoError::from(IoError::other("injected read EIO"))),
        buf,
      );
    }
    self.inner.file_read_at(file, buf, off).await
  }

  async fn file_write_at<B: IoBuf>(
    &self,
    file: &MockFile,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    let idx = self.write_cnt.get() + 1;
    self.write_cnt.set(idx);
    if self.fail_write_on_call.get() == idx {
      self.fail_write_on_call.set(0);
      return (
        Err(HioIoError::from(IoError::other("injected write EIO"))),
        buf,
      );
    }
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
    self.inner.file_close(file).await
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
    if self.fail_rename.get() {
      self.fail_rename.set(false);
      return Err(HioIoError::from(IoError::other("injected rename EIO")));
    }
    self.inner.fs_rename(src, dst).await
  }

  async fn fs_sync_dir(&self, path: PathView<'_>) -> IoResult<()> {
    self.inner.fs_sync_dir(path).await
  }

  async fn fs_read_dir(&self, path: PathView<'_>) -> IoResult<Vec<DirEntry>> {
    self.inner.fs_read_dir(path).await
  }
}

impl FsExtDriver for IoTestDriver {
  type RawHandle = u64;

  unsafe fn register_buf_li(&self, buf_li: &[IoSliceRaw]) -> IoResult<()> {
    if self.registered.get() || buf_li.is_empty() || buf_li.len() > MAX_REG_SLOTS {
      return Err(HioIoError::from(IoError::new(
        IoErrorKind::InvalidInput,
        "invalid fixed buf registration",
      )));
    }
    self.registered.set(true);
    Ok(())
  }

  unsafe fn unregister_buf_li(&self) -> IoResult<()> {
    self.registered.set(false);
    Ok(())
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

pub(super) async fn read_raw(driver: &Rc<IoTestDriver>, path: &Path) -> Result<Vec<u8>, String> {
  let file = OpenOpt::new(Rc::clone(driver))
    .read(true)
    .open(path)
    .await
    .map_err(|e| format!("open raw: {e}"))?;
  let st = file.stat().await.map_err(|e| format!("stat raw: {e}"))?;
  let (res, buf) = file.read_exact_at(vec![0_u8; st.size as usize], 0).await;
  res.map_err(|e| format!("read raw: {e}"))?;
  file.close().await.map_err(|e| format!("close raw: {e}"))?;
  Ok(buf)
}

pub(super) async fn write_raw(
  driver: &Rc<IoTestDriver>,
  path: &Path,
  data: Vec<u8>,
) -> Result<(), String> {
  let file = OpenOpt::new(Rc::clone(driver))
    .read(true)
    .write(true)
    .open(path)
    .await
    .map_err(|e| format!("open raw rw: {e}"))?;
  file
    .set_len(0)
    .await
    .map_err(|e| format!("truncate raw: {e}"))?;
  let (res, _) = file.write_all_at(data, 0).await;
  res.map_err(|e| format!("write raw: {e}"))?;
  file
    .close()
    .await
    .map_err(|e| format!("close raw rw: {e}"))?;
  Ok(())
}

pub(super) fn run_with_driver(
  f: impl AsyncFnOnce(Rc<IoTestDriver>) -> Result<(), String> + Send + 'static,
) {
  Builder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || {
      let res: Result<(), String> = (|| {
        let driver = IoTestDriver::try_new()?;
        let exec = Executor::with_driver_clock(Rc::clone(&driver));
        exec.block_on(hio_exec::cold_pin(|| f(driver)))
      })();
      assert_eq!(res, Ok(()));
    })
    .expect("spawn test thread")
    .join()
    .expect("test thread panicked");
}

pub(super) async fn check_kv(
  cache: &RegionCache<IoTestDriver>,
  key: &[u8],
  expected: &[u8],
) -> Result<(), String> {
  let got = cache
    .get_rc_checked(key)
    .await
    .map_err(|e| format!("get {:?}: {e}", String::from_utf8_lossy(key)))?;
  if got.as_deref() != Some(expected) {
    return test_fail(format!("mismatch for {:?}", String::from_utf8_lossy(key)));
  }
  Ok(())
}

pub(super) async fn put_pairs(
  cache: &RegionCache<IoTestDriver>,
  pairs: &[BytePair<'_>],
) -> Result<(), String> {
  for &(k, v) in pairs {
    cache.put(k, v).await.map_err(|e| format!("put: {e}"))?;
  }
  Ok(())
}

pub(super) async fn open_mode(
  driver: &Rc<IoTestDriver>,
  cfg: &RegionCfg,
  mode: RecoverMode,
  pool: Option<FixedBufPool<IoTestDriver>>,
) -> Result<RegionCache<IoTestDriver>, DiskCacheErr> {
  RegionCache::open_with_pool(Rc::clone(driver), cfg.clone().with_recover_mode(mode), pool).await
}
