use core::{cell::Cell, time::Duration};
use std::{
  io::{Error as StdIoError, ErrorKind as StdIoErrorKind},
  rc::Rc,
};

use hio_mock::{MockDriver, MockFile, MockWake};
use hio_trait::{
  Advise, BufResult, Cap, Clock, DirEntry, DriverCfg, FileStat, FsDriver, FsExtDriver, IoBuf,
  IoBufMut, IoDriver, IoError as HioIoError, IoResult, IoSliceRaw, IoVecBuf, IoVecBufMut,
  OpenOpt as DriverOpenOpt, PathOwned, PathView, SyncMode,
};

pub(super) struct ReclaimTrackDriver {
  inner: Rc<MockDriver>,
  registered: Cell<bool>,
  pub(super) open_cnt: Cell<usize>,
  pub(super) open_tmp_cnt: Cell<usize>,
  pub(super) rename_cnt: Cell<usize>,
  pub(super) sync_dir_cnt: Cell<usize>,
  pub(super) sync_data_cnt: Cell<usize>,
  pub(super) fail_write_on: Cell<usize>,
  pub(super) fail_sync_on: Cell<usize>,
}

impl ReclaimTrackDriver {
  pub(super) fn new() -> Result<Rc<Self>, String> {
    let (inner, _wake) =
      MockDriver::new(&DriverCfg::new()).map_err(|e| format!("mock driver init: {e}"))?;
    Ok(Rc::new(Self {
      inner,
      registered: Cell::new(false),
      open_cnt: Cell::new(0),
      open_tmp_cnt: Cell::new(0),
      rename_cnt: Cell::new(0),
      sync_dir_cnt: Cell::new(0),
      sync_data_cnt: Cell::new(0),
      fail_write_on: Cell::new(0),
      fail_sync_on: Cell::new(0),
    }))
  }

  pub(super) fn reset_counters(&self) {
    self.open_cnt.set(0);
    self.open_tmp_cnt.set(0);
    self.rename_cnt.set(0);
    self.sync_dir_cnt.set(0);
    self.sync_data_cnt.set(0);
    self.fail_write_on.set(0);
    self.fail_sync_on.set(0);
  }
}

impl Clock for ReclaimTrackDriver {
  fn now_ns(&self) -> u64 {
    self.inner.now_ns()
  }
}

impl IoDriver for ReclaimTrackDriver {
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

impl FsDriver for ReclaimTrackDriver {
  type File = MockFile;

  async fn file_open(&self, path: PathView<'_>, opt: DriverOpenOpt) -> IoResult<MockFile> {
    self.open_cnt.set(self.open_cnt.get() + 1);
    if path.as_bytes().ends_with(b".tmp") {
      self.open_tmp_cnt.set(self.open_tmp_cnt.get() + 1);
    }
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
    let fault = self.fail_write_on.get();
    if fault > 0 {
      self.fail_write_on.set(fault - 1);
      if fault == 1 {
        return (
          Err(HioIoError::from(StdIoError::other("injected write fault"))),
          buf,
        );
      }
    }
    self.inner.file_write_at(file, buf, off).await
  }

  async fn file_sync(&self, file: &MockFile, mode: SyncMode) -> IoResult<()> {
    if matches!(mode, SyncMode::Data) {
      self.sync_data_cnt.set(self.sync_data_cnt.get() + 1);
      let fault = self.fail_sync_on.get();
      if fault > 0 {
        self.fail_sync_on.set(fault - 1);
        if fault == 1 {
          return Err(HioIoError::from(StdIoError::other("injected sync fault")));
        }
      }
    }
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
    self.rename_cnt.set(self.rename_cnt.get() + 1);
    self.inner.fs_rename(src, dst).await
  }

  async fn fs_sync_dir(&self, path: PathView<'_>) -> IoResult<()> {
    self.sync_dir_cnt.set(self.sync_dir_cnt.get() + 1);
    self.inner.fs_sync_dir(path).await
  }

  async fn fs_read_dir(&self, path: PathView<'_>) -> IoResult<Vec<DirEntry>> {
    self.inner.fs_read_dir(path).await
  }
}

impl FsExtDriver for ReclaimTrackDriver {
  type RawHandle = u64;

  unsafe fn register_buf_li(&self, buf_li: &[IoSliceRaw]) -> IoResult<()> {
    if self.registered.get() || buf_li.is_empty() {
      return Err(HioIoError::from(StdIoError::new(
        StdIoErrorKind::InvalidInput,
        "bad register",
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
    // SAFETY: delegated to inner `MockDriver`.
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
