use std::{
  io::{Error as IoError, ErrorKind as IoErrorKind},
  path::Path,
  rc::Rc,
  time::Duration,
};

use hio_cache::{DiskCacheErr, RecoverMode, RegionCache, RegionCfg};
use hio_exec::Executor;
use hio_fs::OpenOpt;
use hio_mock::{MockDriver, MockFile, MockWake};
use hio_trait::{
  Advise, BufResult, Cap, Clock, DirEntry, DriverCfg, FileStat, FsDriver, FsExtDriver, IoBuf,
  IoBufMut, IoDriver, IoError as HioIoError, IoResult, IoSliceRaw, IoVecBuf, IoVecBufMut,
  OpenOpt as DriverOpenOpt, PathOwned, PathView, SyncMode,
};

struct DirectEnforcingDriver {
  inner: Rc<MockDriver>,
}

impl DirectEnforcingDriver {
  fn new() -> Self {
    let (inner, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
    Self { inner }
  }
}

impl Clock for DirectEnforcingDriver {
  fn now_ns(&self) -> u64 {
    self.inner.now_ns()
  }
}

impl IoDriver for DirectEnforcingDriver {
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

impl FsDriver for DirectEnforcingDriver {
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
    let align = hio_buf::io_align().max(4096);
    let len = buf.buf_len();
    if !off.is_multiple_of(align as u64) || len == 0 || !len.is_multiple_of(align) {
      return (
        Err(HioIoError::from(IoError::new(
          IoErrorKind::InvalidInput,
          "unaligned O_DIRECT read",
        ))),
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
    let align = hio_buf::io_align().max(4096);
    let len = buf.buf_len();
    if !off.is_multiple_of(align as u64) || len == 0 || !len.is_multiple_of(align) {
      return (
        Err(HioIoError::from(IoError::new(
          IoErrorKind::InvalidInput,
          "unaligned O_DIRECT write",
        ))),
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
    self.inner.fs_rename(src, dst).await
  }

  async fn fs_sync_dir(&self, path: PathView<'_>) -> IoResult<()> {
    self.inner.fs_sync_dir(path).await
  }

  async fn fs_read_dir(&self, path: PathView<'_>) -> IoResult<Vec<DirEntry>> {
    self.inner.fs_read_dir(path).await
  }
}

impl FsExtDriver for DirectEnforcingDriver {
  type RawHandle = u64;

  unsafe fn register_buf_li(&self, buf_li: &[IoSliceRaw]) -> IoResult<()> {
    // SAFETY: delegated to inner `MockDriver`.
    unsafe { self.inner.register_buf_li(buf_li) }
  }

  unsafe fn unregister_buf_li(&self) -> IoResult<()> {
    // SAFETY: delegated to inner `MockDriver`.
    unsafe { self.inner.unregister_buf_li() }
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

#[test]
fn region_default_direct_recovers_zero_padded_tail_strict_and_safe() {
  let driver = Rc::new(DirectEnforcingDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/direct_zero_tail");

  exec.block_on(hio_exec::cold_pin(|| async move {
    let align = hio_buf::io_align().max(4096) as u64;
    let region_byte = align * 8;
    let cfg = RegionCfg::new(dir, 2, region_byte).with_write_buf_byte(0);
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open direct");
    cache.put(b"dk-1", b"dv-1").await.expect("put 1");
    cache.put(b"dk-2", b"dv-2").await.expect("put 2");
    cache.close().await.expect("close");

    // Preallocate / extend region_0000 with sector-aligned zero tail up to full `region_byte`.
    let r0 = dir.join("region_0000.acache");
    let raw_file = OpenOpt::new(Rc::clone(&driver))
      .read(true)
      .write(true)
      .open(&r0)
      .await
      .expect("open raw");
    raw_file.set_len(region_byte).await.expect("extend zeroes");
    raw_file.close().await.expect("close raw");

    for mode in [RecoverMode::Safe, RecoverMode::Strict] {
      let reopened = RegionCache::open(Rc::clone(&driver), cfg.clone().with_recover_mode(mode))
        .await
        .expect("direct zero-tail recovery must succeed");
      assert_eq!(
        reopened.get_rc(b"dk-1").await.expect("get1").as_deref(),
        Some(b"dv-1".as_slice())
      );
      assert_eq!(
        reopened.get_rc(b"dk-2").await.expect("get2").as_deref(),
        Some(b"dv-2".as_slice())
      );
      reopened.close().await.expect("close reopened");
    }
  }));
}

#[test]
fn region_default_direct_recovers_unaligned_513b_torn_tail_safe() {
  let driver = Rc::new(DirectEnforcingDriver::new());
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/direct_torn_tail");

  exec.block_on(hio_exec::cold_pin(|| async move {
    let align = hio_buf::io_align().max(4096) as u64;
    let region_byte = align * 8;
    let cfg = RegionCfg::new(dir, 2, region_byte).with_write_buf_byte(0);
    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open direct");
    cache.put(b"dk-a", b"dv-a").await.expect("put a");
    cache.put(b"dk-b", b"dv-b").await.expect("put b");
    cache.close().await.expect("close");

    // Append 513 unaligned torn bytes at EOF using unbuffered-off raw handle.
    let r0 = dir.join("region_0000.acache");
    let raw_file = OpenOpt::new(Rc::clone(&driver))
      .read(true)
      .write(true)
      .open(&r0)
      .await
      .expect("open raw");
    let st = raw_file.stat().await.expect("stat");
    raw_file
      .set_len(st.size + 513)
      .await
      .expect("append torn 513b");
    raw_file.close().await.expect("close raw");

    let strict_err = RegionCache::open(
      Rc::clone(&driver),
      cfg.clone().with_recover_mode(RecoverMode::Strict),
    )
    .await
    .err()
    .expect("strict must reject unaligned tail");
    assert!(matches!(strict_err, DiskCacheErr::Corrupt));

    let safe = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("safe must truncate 513b torn tail without unaligned O_DIRECT read");
    assert_eq!(
      safe.get_rc(b"dk-a").await.expect("a").as_deref(),
      Some(b"dv-a".as_slice())
    );
    assert_eq!(
      safe.get_rc(b"dk-b").await.expect("b").as_deref(),
      Some(b"dv-b".as_slice())
    );
    safe
      .put(b"dk-c", b"dv-c")
      .await
      .expect("put c after truncate");
    safe.close().await.expect("close safe");

    let strict_after = RegionCache::open(
      Rc::clone(&driver),
      cfg.with_recover_mode(RecoverMode::Strict),
    )
    .await
    .expect("strict after safe truncate");
    assert_eq!(
      strict_after.get_rc(b"dk-c").await.expect("c").as_deref(),
      Some(b"dv-c".as_slice())
    );
  }));
}
