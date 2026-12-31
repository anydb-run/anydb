//! Integration tests for atomic replacement durability modes and failure cleanup.

use std::{
  cell::{Cell, RefCell},
  error::Error as StdError,
  ops::Deref,
  path::Path,
  rc::Rc,
  time::Duration,
};

use hio_fs::{AtomicSyncMode, create_dir, read, read_dir, write, write_atomic_with};
use hio_mock::{MockDriver, MockFile, MockWake};
use hio_trait::{
  Advise, BufResult, Cap, DirEntry, DriverCfg, ErrorKind, FileStat, FsDriver, IoBuf, IoBufMut,
  IoDriver, IoError, IoResult, OpenOpt as DriverOpenOpt, PathView, SyncMode,
};

#[path = "support/mod.rs"]
mod support;

use support::block_on_mock;

/// Directory the atomic tests hang their trees under.
const MOCK_ROOT: &str = "/w";

/// Mock driver paired with its wake handle.
type DriverPair = (Rc<MockDriver>, MockWake);

/// Creates one calm mock driver with its wake handle and its root directory.
fn new_driver() -> Result<DriverPair, Box<dyn StdError>> {
  let (driver, wake) = MockDriver::new(&DriverCfg::new())?;
  block_on_mock(&driver, create_dir(&*driver, MOCK_ROOT))?;
  Ok((driver, wake))
}

/// Mock driver wrapper with injected atomic-write faults and call recording.
struct StatDriver {
  /// Underlying mock backend.
  inner: Rc<MockDriver>,
  /// Size every `file_stat` reports.
  size: u64,
  /// Whether `fs_rename` fails with an injected error.
  fail_rename: bool,
  /// Whether `fs_sync_dir` fails with an injected error.
  fail_sync_dir: bool,
  /// File sync modes requested through this wrapper.
  sync_modes: RefCell<Vec<SyncMode>>,
  /// Number of parent-directory flushes requested through this wrapper.
  sync_dir_calls: Cell<u32>,
}

impl StatDriver {
  /// Wraps `inner` with a fixed metadata size and no injected faults.
  fn new(inner: Rc<MockDriver>, size: u64) -> Self {
    Self {
      inner,
      size,
      fail_rename: false,
      fail_sync_dir: false,
      sync_modes: RefCell::new(Vec::new()),
      sync_dir_calls: Cell::new(0),
    }
  }
}

impl Deref for StatDriver {
  type Target = MockDriver;

  fn deref(&self) -> &MockDriver {
    &self.inner
  }
}

impl IoDriver for StatDriver {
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

impl FsDriver for StatDriver {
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
    self.sync_modes.borrow_mut().push(mode);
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
    let mut stat = self.inner.file_stat(file).await?;
    stat.size = self.size;
    Ok(stat)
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
    if self.fail_rename {
      return Err(IoError::new(ErrorKind::PermissionDenied));
    }
    self.inner.fs_rename(src, dst).await
  }

  async fn fs_sync_dir(&self, path: PathView<'_>) -> IoResult<()> {
    self
      .sync_dir_calls
      .set(self.sync_dir_calls.get().saturating_add(1));
    if self.fail_sync_dir {
      return Err(IoError::new(ErrorKind::Other));
    }
    self.inner.fs_sync_dir(path).await
  }

  async fn fs_read_dir(&self, path: PathView<'_>) -> IoResult<Vec<DirEntry>> {
    self.inner.fs_read_dir(path).await
  }
}

/// Extracts the failure of an atomic write without panicking.
fn atomic_err(res: IoResult<()>) -> Result<IoError, Box<dyn StdError>> {
  match res {
    Ok(()) => Err("the atomic write returned Ok".into()),
    Err(err) => Ok(err),
  }
}

#[test]
fn write_atomic_with_rename_error_removes_tmp_and_keeps_target() -> Result<(), Box<dyn StdError>> {
  let (mock, _wake) = new_driver()?;
  let root = Path::new("/w/atomic-rename-fail");
  let target = root.join("target.bin");
  let tmp_name = "target.bin.tmp";
  block_on_mock(&mock, create_dir(&*mock, root))?;
  block_on_mock(&mock, write(&mock, &target, b"old"))?;

  let driver = Rc::new(StatDriver {
    fail_rename: true,
    ..StatDriver::new(Rc::clone(&mock), 0)
  });
  let err = atomic_err(block_on_mock(
    &driver,
    write_atomic_with(
      &driver,
      &target,
      Some(tmp_name),
      AtomicSyncMode::Full,
      b"new",
    ),
  ))?;
  assert_eq!(err.kind(), ErrorKind::PermissionDenied);
  assert!(
    block_on_mock(&driver, read_dir(&*driver, root))?
      .iter()
      .all(|entry| entry.name_str() != Some(tmp_name)),
    "failed rename must remove the temporary file"
  );
  assert_eq!(block_on_mock(&mock, read(&mock, &target))?, b"old");
  Ok(())
}

#[test]
fn write_atomic_with_propagates_sync_dir_error() -> Result<(), Box<dyn StdError>> {
  let (mock, _wake) = new_driver()?;
  let root = Path::new("/w/atomic-sync-dir-fail");
  let target = root.join("target.bin");
  block_on_mock(&mock, create_dir(&*mock, root))?;

  let driver = Rc::new(StatDriver {
    fail_sync_dir: true,
    ..StatDriver::new(Rc::clone(&mock), 0)
  });
  let err = atomic_err(block_on_mock(
    &driver,
    write_atomic_with(
      &driver,
      &target,
      Some("target.bin.tmp"),
      AtomicSyncMode::Full,
      b"new",
    ),
  ))?;
  assert_eq!(err.kind(), ErrorKind::Other);
  assert_eq!(driver.sync_dir_calls.get(), 1);
  assert_eq!(block_on_mock(&mock, read(&mock, &target))?, b"new");
  Ok(())
}

#[test]
fn write_atomic_with_sync_modes_select_file_and_directory_flushes() -> Result<(), Box<dyn StdError>>
{
  let (mock, _wake) = new_driver()?;
  let root = Path::new("/w/atomic-sync-modes");
  block_on_mock(&mock, create_dir(&*mock, root))?;

  for (idx, (mode, want_mode, want_dir_calls)) in [
    (AtomicSyncMode::None, None, 0_u32),
    (AtomicSyncMode::Data, Some(SyncMode::Data), 1_u32),
    (AtomicSyncMode::Full, Some(SyncMode::Full), 1_u32),
  ]
  .into_iter()
  .enumerate()
  {
    let target = root.join(format!("mode-{idx}.bin"));
    let driver = Rc::new(StatDriver::new(Rc::clone(&mock), 0));
    block_on_mock(
      &driver,
      write_atomic_with(&driver, &target, Some("mode.tmp"), mode, b"payload"),
    )?;
    assert_eq!(driver.sync_modes.borrow().first().copied(), want_mode);
    assert_eq!(driver.sync_dir_calls.get(), want_dir_calls);
  }
  Ok(())
}
