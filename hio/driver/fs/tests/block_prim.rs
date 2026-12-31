//! Tests for custom-aligned `FixedBufPool`, `preallocate`, and block primitives.

use std::{
  cell::Cell,
  env::temp_dir,
  fs,
  future::Future,
  path::PathBuf,
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use hio_buf::{ALIGN_16K, block_io_align, io_align};
use hio_fs::{FixedBufPool, OpenOpt};
use hio_mock::MockDriver;
use hio_trait::{
  Advise, BufResult, Cap, DirEntry, DriverCfg, ErrorKind, FileStat, FsDriver, FsExtDriver, IoBuf,
  IoBufMut, IoDriver, IoError, IoResult, IoSliceRaw, IoVecBuf, IoVecBufMut,
  OpenOpt as DriverOpenOpt, PathOwned, PathView, SyncMode,
};

struct RegMockDriver {
  inner: Rc<MockDriver>,
  reg_align_ok: Cell<bool>,
  block_size: Cell<u64>,
  sector_byte: Cell<u32>,
  discard_calls: Cell<u32>,
}

impl RegMockDriver {
  fn new() -> Self {
    let (inner, _) = MockDriver::new(&DriverCfg::default()).unwrap();
    Self {
      inner,
      reg_align_ok: Cell::new(true),
      block_size: Cell::new(0),
      sector_byte: Cell::new(0),
      discard_calls: Cell::new(0),
    }
  }
}

impl IoDriver for RegMockDriver {
  type Wake = <MockDriver as IoDriver>::Wake;

  fn cap(&self) -> Cap {
    let mut cap = self.inner.cap();
    cap.fixed_buf = true;
    cap
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    self.inner.submit_wait(timeout)
  }

  fn flush_submit(&self) -> IoResult<usize> {
    self.inner.flush_submit()
  }

  fn local_wake(&self) -> Self::Wake {
    self.inner.local_wake()
  }
}

impl FsDriver for RegMockDriver {
  type File = <MockDriver as FsDriver>::File;

  fn file_open<'a, 'b>(
    &'a self,
    path: PathView<'b>,
    opt: DriverOpenOpt,
  ) -> impl Future<Output = IoResult<Self::File>> + use<'a, 'b> {
    self.inner.file_open(path, opt)
  }

  fn file_read_at<'a, B: IoBufMut>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.file_read_at(file, buf, off)
  }

  fn file_write_at<'a, B: IoBuf>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.file_write_at(file, buf, off)
  }

  fn file_sync<'a>(
    &'a self,
    file: &'a Self::File,
    mode: SyncMode,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.file_sync(file, mode)
  }

  fn file_set_len<'a>(
    &'a self,
    file: &'a Self::File,
    len: u64,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.file_set_len(file, len)
  }

  fn file_alloc<'a>(
    &'a self,
    file: &'a Self::File,
    off: u64,
    len: u64,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.file_alloc(file, off, len)
  }

  fn file_advise<'a>(
    &'a self,
    file: &'a Self::File,
    off: u64,
    len: u64,
    mode: Advise,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.file_advise(file, off, len, mode)
  }

  fn file_stat<'a>(
    &'a self,
    file: &'a Self::File,
  ) -> impl Future<Output = IoResult<FileStat>> + use<'a> {
    self.inner.file_stat(file)
  }

  fn file_block_size_byte<'a>(
    &'a self,
    _file: &'a Self::File,
  ) -> impl Future<Output = IoResult<u64>> + use<'a> {
    let value = self.block_size.get();
    async move { Ok(value) }
  }

  fn file_logical_sector_byte<'a>(
    &'a self,
    _file: &'a Self::File,
  ) -> impl Future<Output = IoResult<u32>> + use<'a> {
    let value = self.sector_byte.get();
    async move { Ok(value) }
  }

  fn file_discard_range<'a>(
    &'a self,
    _file: &'a Self::File,
    _offset: u64,
    _len: u64,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    self
      .discard_calls
      .set(self.discard_calls.get().saturating_add(1));
    async move { Ok(()) }
  }

  fn file_close<'a>(&'a self, file: Self::File) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.file_close(file)
  }

  fn fs_stat<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<FileStat>> + use<'a, 'b> {
    self.inner.fs_stat(path)
  }

  fn fs_mkdir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    self.inner.fs_mkdir(path)
  }

  fn fs_mkdir_all<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    self.inner.fs_mkdir_all(path)
  }

  fn fs_unlink<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    self.inner.fs_unlink(path)
  }

  fn fs_rmdir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    self.inner.fs_rmdir(path)
  }

  fn fs_rename<'a, 'b, 'c>(
    &'a self,
    src: PathView<'b>,
    dst: PathView<'c>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b, 'c> {
    self.inner.fs_rename(src, dst)
  }

  fn fs_sync_dir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    self.inner.fs_sync_dir(path)
  }

  fn fs_read_dir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<Vec<DirEntry>>> + use<'a, 'b> {
    self.inner.fs_read_dir(path)
  }
}

impl FsExtDriver for RegMockDriver {
  type RawHandle = u64;

  unsafe fn register_buf_li(&self, buf_li: &[IoSliceRaw]) -> IoResult<()> {
    let min_align = block_io_align();
    let all_ok = buf_li
      .iter()
      .all(|s| s.ptr.addr().is_multiple_of(min_align));
    self.reg_align_ok.set(all_ok);
    Ok(())
  }

  unsafe fn unregister_buf_li(&self) -> IoResult<()> {
    Ok(())
  }

  unsafe fn file_from_raw(&self, _raw: Self::RawHandle) -> IoResult<Self::File> {
    Err(IoError::new(ErrorKind::Unsupported))
  }

  fn file_readv_at<'a, B: IoVecBufMut>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.file_readv_at(file, buf, off)
  }

  fn file_writev_at<'a, B: IoVecBuf>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.file_writev_at(file, buf, off)
  }

  fn file_try_lock_range<'a>(
    &'a self,
    file: &'a Self::File,
    off: u64,
    len: u64,
    exclusive: bool,
  ) -> impl Future<Output = IoResult<bool>> + use<'a> {
    self.inner.file_try_lock_range(file, off, len, exclusive)
  }

  fn file_unlock_range<'a>(
    &'a self,
    file: &'a Self::File,
    off: u64,
    len: u64,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.file_unlock_range(file, off, len)
  }

  fn fs_read_link<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<PathOwned>> + use<'a, 'b> {
    self.inner.fs_read_link(path)
  }

  fn fs_symlink<'a, 'b, 'c>(
    &'a self,
    src: PathView<'b>,
    dst: PathView<'c>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b, 'c> {
    self.inner.fs_symlink(src, dst)
  }

  fn fs_hard_link<'a, 'b, 'c>(
    &'a self,
    src: PathView<'b>,
    dst: PathView<'c>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b, 'c> {
    self.inner.fs_hard_link(src, dst)
  }

  fn fs_set_time<'a, 'b>(
    &'a self,
    path: PathView<'b>,
    atime_ns: Option<i64>,
    mtime_ns: Option<i64>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    self.inner.fs_set_time(path, atime_ns, mtime_ns)
  }
}

#[test]
fn fixed_buf_pool_16k_alignment_and_validation() {
  let drv = Rc::new(RegMockDriver::new());
  let align = block_io_align().max(ALIGN_16K);
  let pool = FixedBufPool::new_16k(Rc::clone(&drv), 4, align * 2).unwrap();
  assert_eq!(pool.align(), align);
  assert!(drv.reg_align_ok.get());

  let buf = pool.try_acquire().unwrap();
  assert_eq!(buf.align(), align);
  assert_eq!(buf.as_ptr().addr() % align, 0);
  drop(buf);
  pool.unregister().unwrap();

  // Reject non-power-of-two or unaligned block size.
  assert_eq!(
    FixedBufPool::new_with_align(Rc::clone(&drv), 2, align, align + 1)
      .unwrap_err()
      .kind(),
    ErrorKind::InvalidInput
  );
  assert_eq!(
    FixedBufPool::new_with_align(Rc::clone(&drv), 2, align + 512, align)
      .unwrap_err()
      .kind(),
    ErrorKind::InvalidInput
  );
  if io_align() > 512 {
    assert_eq!(
      FixedBufPool::new_with_align(drv, 2, 4096, 512)
        .unwrap_err()
        .kind(),
      ErrorKind::InvalidInput
    );
  }
}

#[test]
fn file_block_methods_dispatch_through_fs_driver() {
  let drv = Rc::new(RegMockDriver::new());
  drv.block_size.set(96 * 1024);
  drv.sector_byte.set(8192);
  let file = hio_test_support::block_on_steps(
    OpenOpt::new(Rc::clone(&drv))
      .read(true)
      .write(true)
      .create(true)
      .open("/block-dispatch.bin"),
    || {
      let _ = drv.inner.tick();
    },
  )
  .expect("open mock file");

  let size = hio_test_support::block_on_steps(file.block_size_byte(), || {
    let _ = drv.inner.tick();
  })
  .expect("query block size");
  assert_eq!(size, 96 * 1024, "block size must come from the driver hook");

  let sector = hio_test_support::block_on_steps(file.logical_sector_byte(), || {
    let _ = drv.inner.tick();
  })
  .expect("query logical sector");
  assert_eq!(sector, 8192, "sector size must come from the driver hook");

  hio_test_support::block_on_steps(file.discard_range(0, 4096), || {
    let _ = drv.inner.tick();
  })
  .expect("discard range");
  assert_eq!(drv.discard_calls.get(), 1, "discard must reach the driver");

  hio_test_support::block_on_steps(file.discard_range(0, 0), || {
    let _ = drv.inner.tick();
  })
  .expect("zero-length discard");
  let overflow = hio_test_support::block_on_steps(file.discard_range(u64::MAX, 1), || {
    let _ = drv.inner.tick();
  })
  .expect_err("overflowing discard");
  assert_eq!(overflow.kind(), ErrorKind::InvalidInput);
  assert_eq!(
    drv.discard_calls.get(),
    1,
    "validation must reject before reaching the driver"
  );

  hio_test_support::block_on_steps(file.close(), || {
    let _ = drv.inner.tick();
  })
  .expect("close mock file");
}

#[cfg(all(not(miri), any(target_os = "macos", target_os = "linux")))]
#[path = "support/os.rs"]
mod os_driver;

#[cfg(all(not(miri), any(target_os = "macos", target_os = "linux")))]
mod os_block_tests {
  #[cfg(target_os = "linux")]
  use hio_linux::LinuxDriver as TestDriver;
  #[cfg(target_os = "macos")]
  use hio_mac::MacDriver as TestDriver;

  use super::*;

  fn temp_file(tag: &str) -> PathBuf {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|d| d.as_nanos())
      .unwrap_or_default();
    temp_dir().join(format!("hio-fs-block-{tag}-{}-{nanos}.bin", process::id()))
  }

  #[test]
  fn file_preallocate_size_sector_and_discard() {
    let (driver, _wake) = TestDriver::new(&DriverCfg::default()).unwrap();
    let path = temp_file("prim");
    struct Clean(PathBuf);
    impl Drop for Clean {
      fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
      }
    }
    let _clean = Clean(path.clone());

    os_driver::block_on_os(
      &driver,
      Box::pin(async {
        let file = OpenOpt::new(Rc::clone(&driver))
          .read(true)
          .write(true)
          .create(true)
          .truncate(true)
          .open(&path)
          .await
          .unwrap();
        let target = 64 * 1024_u64;
        file.preallocate(target).await.unwrap();
        assert_eq!(file.block_size_byte().await.unwrap(), target);
        assert!(file.logical_sector_byte().await.unwrap() >= 512);

        file.discard_range(0, 0).await.unwrap();
        assert_eq!(
          file.discard_range(u64::MAX, 1).await.unwrap_err().kind(),
          ErrorKind::InvalidInput
        );

        let discard_res = file.discard_range(0, 16 * 1024).await;
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        discard_res.unwrap();
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        assert_eq!(discard_res.unwrap_err().kind(), ErrorKind::Unsupported);

        file.close().await.unwrap();
      }),
    );
  }
}
