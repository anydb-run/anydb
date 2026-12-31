//! Boundary coverage of the vector-capacity guard used by `read_to_end`.
//!
//! The tests drive the public `File::read_to_end` path over the mock driver, so
//! the size check is exercised through the same calls a caller makes.

use std::{future::Future, io::ErrorKind, ops::Deref, path::Path, rc::Rc, time::Duration};

use hio_fs::{File, create_dir_all, write};
use hio_mock::{MockDriver, MockFile, MockWake};
use hio_test_support::block_on_steps;
use hio_trait::{
  Advise, BufResult, Cap, DirEntry, DriverCfg, FileStat, FsDriver, IoBuf, IoBufMut, IoDriver,
  IoResult, OpenOpt as DriverOpenOpt, PathView, SyncMode,
};

/// Bytes transferred by one positional read of `read_to_end`.
const READ_CHUNK: usize = 64 * 1024;

/// Largest capacity a `Vec<u8>` can hold.
const VEC_MAX: usize = isize::MAX as usize;

/// Directory the mock tests hang their files under.
const MOCK_ROOT: &str = "/w";

/// Creates one calm mock driver, its wake handle and its root directory.
fn new_driver() -> (Rc<MockDriver>, MockWake) {
  let (driver, wake) = MockDriver::new(&DriverCfg::new()).expect("create the mock driver");
  block_on_mock(&driver, create_dir_all(&*driver, MOCK_ROOT)).expect("create the mock root");
  (driver, wake)
}

/// Drives `fut` to completion by polling it between mock loop steps.
fn block_on_mock<F: Future>(driver: &MockDriver, fut: F) -> F::Output {
  block_on_steps(fut, || {
    let _ = driver.tick();
  })
}

/// Mock driver whose metadata reports a fixed size, so the capacity guard runs
/// without allocating the reported bytes. Every other call forwards to the mock.
struct StatDriver {
  /// Underlying mock backend.
  inner: Rc<MockDriver>,
  /// Size every `file_stat` reports.
  size: u64,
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
    self.inner.fs_rename(src, dst).await
  }

  async fn fs_sync_dir(&self, path: PathView<'_>) -> IoResult<()> {
    self.inner.fs_sync_dir(path).await
  }

  async fn fs_read_dir(&self, path: PathView<'_>) -> IoResult<Vec<DirEntry>> {
    self.inner.fs_read_dir(path).await
  }
}

#[test]
fn read_to_end_rejects_sizes_past_vec_max() {
  let (mock, _wake) = new_driver();
  let path = Path::new("/w/cap.bin");
  block_on_mock(&mock, write(&mock, path, b"abcd")).expect("write the file");
  for size in [
    (VEC_MAX - READ_CHUNK + 1) as u64,
    VEC_MAX as u64,
    usize::MAX as u64,
    u64::MAX,
  ] {
    let driver = Rc::new(StatDriver {
      inner: Rc::clone(&mock),
      size,
    });
    let file = block_on_mock(&driver, File::open(Rc::clone(&driver), path)).expect("open the file");
    let err = block_on_mock(&driver, file.read_to_end(0, u64::MAX))
      .expect_err("a size past the vector limit must fail");
    assert_eq!(err.kind(), ErrorKind::InvalidData, "size {size}");
    block_on_mock(&driver, file.close()).expect("release the handle");
  }
}

#[test]
fn read_to_end_grows_across_multiple_chunks() {
  let (driver, _wake) = new_driver();
  let path = Path::new("/w/grow.bin");
  let payload = vec![0x5a_u8; READ_CHUNK + 17];
  block_on_mock(&driver, write(&driver, path, &payload)).expect("write the file");
  let file = block_on_mock(&driver, File::open(Rc::clone(&driver), path)).expect("open the file");
  // A zero bound reserves one chunk up front, so the read has to grow.
  let body = block_on_mock(&driver, file.read_to_end(0, 0)).expect("read the file");
  assert_eq!(body, payload);
  block_on_mock(&driver, file.close()).expect("release the handle");
}

#[test]
fn read_to_end_with_nonzero_offset_checks_remaining_size() {
  let (mock, _wake) = new_driver();
  let path = Path::new("/w/cap.bin");
  block_on_mock(&mock, write(&mock, path, b"abcd")).expect("write the file");
  let driver = Rc::new(StatDriver {
    inner: Rc::clone(&mock),
    size: (VEC_MAX - READ_CHUNK + 10) as u64,
  });
  let file = block_on_mock(&driver, File::open(Rc::clone(&driver), path)).expect("open the file");
  // The remaining size after the offset is one byte past the last chunk.
  let err = block_on_mock(&driver, file.read_to_end(9, u64::MAX))
    .expect_err("the remaining size must be checked against the limit");
  assert_eq!(err.kind(), ErrorKind::InvalidData);
  // A bound below the limit still reads the real bytes to EOF.
  let body = block_on_mock(&driver, file.read_to_end(0, 8)).expect("read with a bound");
  assert_eq!(body, b"abcd");
  block_on_mock(&driver, file.close()).expect("release the handle");
}
