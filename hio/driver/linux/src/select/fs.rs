//! File and filesystem driver over the two Linux backends.

use std::{
  fs::{Metadata, OpenOptions, canonicalize, symlink_metadata},
  future::Future,
  os::{
    fd::{AsRawFd, OwnedFd, RawFd},
    unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt},
  },
  path::Path,
};

#[cfg(feature = "poll")]
use hio_epoll::EpollFile;
#[cfg(feature = "poll")]
use hio_linux_sys::block::{
  block_size_byte_blk_fd, default_sector_byte, discard_block_fd, dup_cloexec,
  logical_sector_byte_blk_fd, punch_hole_fd,
};
#[cfg(feature = "poll")]
use hio_posix::fs::MAX_OFF;
use hio_trait::{
  Advise, BufResult, BulkDirEntry, DirEntry, ErrorKind, FileStat, FsBulkDirDriver, FsDriver,
  FsExtDriver, IoBuf, IoBufMut, IoError, IoResult, IoSliceRaw, IoVecBuf, IoVecBufMut, OpenOpt,
  PathOwned, PathView, SyncMode, VolumeInfo,
};
#[cfg(all(feature = "uring", feature = "poll"))]
use hio_trait::{TXT_FOREIGN_HANDLE, foreign_handle};
#[cfg(feature = "uring")]
use hio_uring::UringFile;

use super::LinuxDriver;
#[cfg(feature = "poll")]
use super::unsupported;

/// Message reported when fixed-buffer I/O is requested from a readiness loop.
#[cfg(feature = "poll")]
const TXT_NO_FIXED_BUF: &str = "the epoll backend does not support fixed buffers";

/// File handle adopted by one loop.
pub enum LinuxFile {
  /// File driven by an `io_uring` loop.
  #[cfg(feature = "uring")]
  Uring(UringFile),
  /// File driven by an `epoll` loop.
  #[cfg(feature = "poll")]
  Poll(EpollFile),
}

impl LinuxFile {
  /// Raw descriptor, or `-1` once the handle was closed.
  #[inline]
  pub fn raw_fd(&self) -> RawFd {
    forward_enum!(self, LinuxFile, |file| file.raw_fd())
  }
}

impl AsRawFd for LinuxFile {
  #[inline]
  fn as_raw_fd(&self) -> RawFd {
    self.raw_fd()
  }
}

impl LinuxDriver {
  /// Claims an existing block device for offline provisioning. The caller
  /// supplies the authorized device number, never a number inferred here.
  pub fn open_block_exclusive(&self, path: &Path, expected_dev: u64) -> IoResult<LinuxFile> {
    let check = |meta: Metadata| {
      if !meta.file_type().is_block_device() || meta.rdev() != expected_dev {
        return Err(IoError::new(ErrorKind::InvalidInput));
      }
      Ok(())
    };
    let path = canonicalize(path)?;
    check(symlink_metadata(&path)?)?;
    let file = OpenOptions::new()
      .read(true)
      .write(true)
      .custom_flags(libc::O_DIRECT | libc::O_EXCL | libc::O_NOFOLLOW)
      .open(path)?;
    check(file.metadata()?)?;
    self.file_from_owned_fd(file.into())
  }

  /// Adopts a file without reopening it. An error drops the owned descriptor.
  pub fn file_from_owned_fd(&self, fd: OwnedFd) -> IoResult<LinuxFile> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = &fd;
    forward_map!(self, LinuxFile, |driver| driver.file_from_owned_fd(fd))
  }

  /// Registers `buf_li` as the fixed buffers of this driver.
  ///
  /// # Safety
  ///
  /// Every buffer in `buf_li` must stay valid, and neither be freed nor
  /// reallocated, until [`Self::unregister_buf_li`] returns or the driver is
  /// dropped.
  pub unsafe fn register_buf_li(&self, buf_li: &[IoSliceRaw]) -> IoResult<()> {
    match self {
      #[cfg(feature = "uring")]
      Self::Uring(driver) => {
        // SAFETY: forwarded from this method's contract.
        unsafe { driver.register_buf_li(buf_li) }
      }
      // The readiness loop keeps no fixed-buffer table at all, so it reports
      // the capability instead of accepting a registration it would ignore.
      #[cfg(feature = "poll")]
      Self::Poll(_) => {
        let _ = buf_li;
        Err(unsupported(TXT_NO_FIXED_BUF))
      }
      #[cfg(not(any(feature = "uring", feature = "poll")))]
      _ => {
        let _ = buf_li;
        match *self {}
      }
    }
  }

  /// Drops the fixed-buffer registration of this driver.
  pub fn unregister_buf_li(&self) -> IoResult<()> {
    match self {
      #[cfg(feature = "uring")]
      Self::Uring(driver) => driver.unregister_buf_li(),
      // Nothing was ever registered on the readiness loop.
      #[cfg(feature = "poll")]
      Self::Poll(_) => Ok(()),
      #[cfg(not(any(feature = "uring", feature = "poll")))]
      _ => match *self {},
    }
  }

  /// Reads into registered fixed buffer `buf_index` at `off`.
  ///
  /// # Safety
  ///
  /// `[ptr, ptr + len)` must lie within the buffer registered at `buf_index`
  /// and stay unaliased until the returned future finishes or is cancelled and
  /// reaped.
  pub async unsafe fn file_read_fixed_at(
    &self,
    file: &LinuxFile,
    buf_index: u16,
    ptr: *mut u8,
    len: usize,
    off: u64,
  ) -> IoResult<usize> {
    match (self, file) {
      #[cfg(feature = "uring")]
      (Self::Uring(driver), LinuxFile::Uring(file)) => {
        // SAFETY: forwarded from this method's contract.
        unsafe { driver.file_read_fixed_at(file, buf_index, ptr, len, off) }.await
      }
      #[cfg(feature = "poll")]
      (Self::Poll(_), LinuxFile::Poll(_)) => {
        let _ = (buf_index, ptr, len, off);
        Err(unsupported(TXT_NO_FIXED_BUF))
      }
      #[cfg(all(feature = "uring", feature = "poll"))]
      _ => Err(foreign_handle(TXT_FOREIGN_HANDLE)),
      #[cfg(not(any(feature = "uring", feature = "poll")))]
      _ => {
        let _ = (buf_index, ptr, len, off);
        match *self {}
      }
    }
  }

  /// Writes from registered fixed buffer `buf_index` at `off`.
  ///
  /// # Safety
  ///
  /// `[ptr, ptr + len)` must lie within the buffer registered at `buf_index`
  /// and stay valid and immutable until the returned future finishes or is
  /// cancelled and reaped.
  pub async unsafe fn file_write_fixed_at(
    &self,
    file: &LinuxFile,
    buf_index: u16,
    ptr: *const u8,
    len: usize,
    off: u64,
  ) -> IoResult<usize> {
    match (self, file) {
      #[cfg(feature = "uring")]
      (Self::Uring(driver), LinuxFile::Uring(file)) => {
        // SAFETY: forwarded from this method's contract.
        unsafe { driver.file_write_fixed_at(file, buf_index, ptr, len, off) }.await
      }
      #[cfg(feature = "poll")]
      (Self::Poll(_), LinuxFile::Poll(_)) => {
        let _ = (buf_index, ptr, len, off);
        Err(unsupported(TXT_NO_FIXED_BUF))
      }
      #[cfg(all(feature = "uring", feature = "poll"))]
      _ => Err(foreign_handle(TXT_FOREIGN_HANDLE)),
      #[cfg(not(any(feature = "uring", feature = "poll")))]
      _ => {
        let _ = (buf_index, ptr, len, off);
        match *self {}
      }
    }
  }

  /// Queries usable capacity in bytes (`BLKGETSIZE64` on Linux block devices,
  /// asynchronous `stat` size on regular files).
  pub async fn block_size_byte(&self, file: &LinuxFile) -> IoResult<u64> {
    match (self, file) {
      #[cfg(feature = "uring")]
      (Self::Uring(driver), LinuxFile::Uring(file)) => driver.block_size_byte(file).await,
      #[cfg(feature = "poll")]
      (Self::Poll(driver), LinuxFile::Poll(file)) => {
        let st = driver.file_stat(file).await?;
        if (st.mode & libc::S_IFMT) == libc::S_IFBLK {
          let dup = dup_cloexec(file.raw_fd())?;
          let pool = driver.fs_pool()?;
          return pool
            .run_blocking(move || block_size_byte_blk_fd(dup.as_raw_fd()))
            .await;
        }
        Ok(st.size)
      }
      #[cfg(all(feature = "uring", feature = "poll"))]
      _ => Err(foreign_handle(TXT_FOREIGN_HANDLE)),
      #[cfg(not(any(feature = "uring", feature = "poll")))]
      _ => {
        let _ = file;
        match *self {}
      }
    }
  }

  /// Queries logical sector size in bytes (`BLKSSZGET` on Linux block devices,
  /// page size / 4096 on regular files).
  pub async fn logical_sector_byte(&self, file: &LinuxFile) -> IoResult<u32> {
    match (self, file) {
      #[cfg(feature = "uring")]
      (Self::Uring(driver), LinuxFile::Uring(file)) => driver.logical_sector_byte(file).await,
      #[cfg(feature = "poll")]
      (Self::Poll(driver), LinuxFile::Poll(file)) => {
        let st = driver.file_stat(file).await?;
        if (st.mode & libc::S_IFMT) == libc::S_IFBLK {
          let dup = dup_cloexec(file.raw_fd())?;
          let pool = driver.fs_pool()?;
          return pool
            .run_blocking(move || logical_sector_byte_blk_fd(dup.as_raw_fd()))
            .await;
        }
        Ok(default_sector_byte())
      }
      #[cfg(all(feature = "uring", feature = "poll"))]
      _ => Err(foreign_handle(TXT_FOREIGN_HANDLE)),
      #[cfg(not(any(feature = "uring", feature = "poll")))]
      _ => {
        let _ = file;
        match *self {}
      }
    }
  }

  /// Discards `[offset, offset + len)` via `BLKDISCARD` on block devices or
  /// `fallocate(FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE)` on regular files.
  pub async fn discard_range(&self, file: &LinuxFile, offset: u64, len: u64) -> IoResult<()> {
    if len == 0 {
      return Ok(());
    }
    if offset.checked_add(len).is_none() {
      return Err(IoError::new(ErrorKind::InvalidInput));
    }
    match (self, file) {
      #[cfg(feature = "uring")]
      (Self::Uring(driver), LinuxFile::Uring(file)) => {
        driver.discard_range(file, offset, len).await
      }
      #[cfg(feature = "poll")]
      (Self::Poll(driver), LinuxFile::Poll(file)) => {
        let st = driver.file_stat(file).await?;
        match st.mode & libc::S_IFMT {
          libc::S_IFBLK => {
            let dup = dup_cloexec(file.raw_fd())?;
            let pool = driver.fs_pool()?;
            pool
              .run_blocking_unit(move || discard_block_fd(dup.as_raw_fd(), offset, len))
              .await
          }
          libc::S_IFREG => {
            if offset.checked_add(len).is_none_or(|end| end > MAX_OFF) {
              return Err(IoError::new(ErrorKind::InvalidInput));
            }
            let dup = dup_cloexec(file.raw_fd())?;
            let pool = driver.fs_pool()?;
            pool
              .run_blocking_unit(move || punch_hole_fd(dup.as_raw_fd(), offset, len))
              .await
          }
          _ => Err(IoError::new(ErrorKind::Unsupported)),
        }
      }
      #[cfg(all(feature = "uring", feature = "poll"))]
      _ => Err(foreign_handle(TXT_FOREIGN_HANDLE)),
      #[cfg(not(any(feature = "uring", feature = "poll")))]
      _ => {
        let _ = (file, offset, len);
        match *self {}
      }
    }
  }

  /// Preallocates and extends `file` to at least `len` bytes using `fallocate`.
  pub async fn preallocate(&self, file: &LinuxFile, len: u64) -> IoResult<()> {
    if len == 0 {
      return Ok(());
    }
    let st = self.file_stat(file).await?;
    if st.size >= len {
      return Ok(());
    }
    self.file_alloc(file, 0, len).await?;
    let after = self.file_stat(file).await?;
    if after.size < len {
      self.file_set_len(file, len).await?;
    }
    Ok(())
  }
}

impl FsDriver for LinuxDriver {
  type File = LinuxFile;

  fn file_open<'a, 'b>(
    &'a self,
    path: PathView<'b>,
    opt: OpenOpt,
  ) -> impl Future<Output = IoResult<Self::File>> + use<'a, 'b> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = (&path, opt);
    forward_async_map!(
      self,
      |driver| driver.file_open(path, opt),
      |res| res.map(LinuxFile::Uring),
      |res| res.map(LinuxFile::Poll)
    )
  }

  fn file_read_at<'a, B: IoBufMut>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = (&buf, off);
    forward_async_pair!(
      self,
      file,
      LinuxFile,
      |driver, file| driver.file_read_at(file, buf, off),
      (Err(foreign_handle(TXT_FOREIGN_HANDLE)), buf)
    )
  }

  fn file_write_at<'a, B: IoBuf>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = (&buf, off);
    forward_async_pair!(
      self,
      file,
      LinuxFile,
      |driver, file| driver.file_write_at(file, buf, off),
      (Err(foreign_handle(TXT_FOREIGN_HANDLE)), buf)
    )
  }

  fn file_sync<'a>(
    &'a self,
    file: &'a Self::File,
    mode: SyncMode,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = mode;
    forward_async_pair!(
      self,
      file,
      LinuxFile,
      |driver, file| driver.file_sync(file, mode),
      Err(foreign_handle(TXT_FOREIGN_HANDLE))
    )
  }

  fn file_set_len<'a>(
    &'a self,
    file: &'a Self::File,
    len: u64,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = len;
    forward_async_pair!(
      self,
      file,
      LinuxFile,
      |driver, file| driver.file_set_len(file, len),
      Err(foreign_handle(TXT_FOREIGN_HANDLE))
    )
  }

  fn file_alloc<'a>(
    &'a self,
    file: &'a Self::File,
    off: u64,
    len: u64,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = (off, len);
    forward_async_pair!(
      self,
      file,
      LinuxFile,
      |driver, file| driver.file_alloc(file, off, len),
      Err(foreign_handle(TXT_FOREIGN_HANDLE))
    )
  }

  fn file_advise<'a>(
    &'a self,
    file: &'a Self::File,
    off: u64,
    len: u64,
    mode: Advise,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = (off, len, mode);
    forward_async_pair!(
      self,
      file,
      LinuxFile,
      |driver, file| driver.file_advise(file, off, len, mode),
      Err(foreign_handle(TXT_FOREIGN_HANDLE))
    )
  }

  fn file_block_size_byte<'a>(
    &'a self,
    file: &'a Self::File,
  ) -> impl Future<Output = IoResult<u64>> + use<'a> {
    LinuxDriver::block_size_byte(self, file)
  }

  fn file_logical_sector_byte<'a>(
    &'a self,
    file: &'a Self::File,
  ) -> impl Future<Output = IoResult<u32>> + use<'a> {
    LinuxDriver::logical_sector_byte(self, file)
  }

  fn file_discard_range<'a>(
    &'a self,
    file: &'a Self::File,
    offset: u64,
    len: u64,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    LinuxDriver::discard_range(self, file, offset, len)
  }

  fn file_stat<'a>(
    &'a self,
    file: &'a Self::File,
  ) -> impl Future<Output = IoResult<FileStat>> + use<'a> {
    forward_async_pair!(
      self,
      file,
      LinuxFile,
      |driver, file| driver.file_stat(file),
      Err(foreign_handle(TXT_FOREIGN_HANDLE))
    )
  }

  fn file_close<'a>(&'a self, file: Self::File) -> impl Future<Output = IoResult<()>> + use<'a> {
    forward_async_pair!(
      self,
      file,
      LinuxFile,
      |driver, file| driver.file_close(file),
      Err(foreign_handle(TXT_FOREIGN_HANDLE))
    )
  }

  fn fs_stat<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<FileStat>> + use<'a, 'b> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = &path;
    forward_async!(self, |driver| driver.fs_stat(path))
  }

  fn fs_mkdir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = &path;
    forward_async!(self, |driver| driver.fs_mkdir(path))
  }

  fn fs_mkdir_all<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = &path;
    forward_async!(self, |driver| driver.fs_mkdir_all(path))
  }

  fn fs_unlink<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = &path;
    forward_async!(self, |driver| driver.fs_unlink(path))
  }

  fn fs_rmdir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = &path;
    forward_async!(self, |driver| driver.fs_rmdir(path))
  }

  fn fs_rename<'a, 'b, 'c>(
    &'a self,
    src: PathView<'b>,
    dst: PathView<'c>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b, 'c> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = (&src, &dst);
    forward_async!(self, |driver| driver.fs_rename(src, dst))
  }

  fn fs_sync_dir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = &path;
    forward_async!(self, |driver| driver.fs_sync_dir(path))
  }

  fn fs_read_dir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<Vec<DirEntry>>> + use<'a, 'b> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = &path;
    forward_async!(self, |driver| driver.fs_read_dir(path))
  }
}

impl FsExtDriver for LinuxDriver {
  type RawHandle = RawFd;

  /// # Safety
  /// Forwarded from [`hio_trait::FsExtDriver::register_buf_li`]: every buffer
  /// must stay valid until unregistration or driver drop.
  unsafe fn register_buf_li(&self, buf_li: &[IoSliceRaw]) -> IoResult<()> {
    // SAFETY: forwarded from this method's contract.
    unsafe { LinuxDriver::register_buf_li(self, buf_li) }
  }

  /// # Safety
  /// No fixed transfer may still reference a registered buffer.
  unsafe fn unregister_buf_li(&self) -> IoResult<()> {
    LinuxDriver::unregister_buf_li(self)
  }

  /// # Safety
  /// `raw` must be an open descriptor whose exclusive ownership moves into the
  /// driver on success, exactly as the contract of the inner backend requires.
  unsafe fn file_from_raw(&self, raw: Self::RawHandle) -> IoResult<Self::File> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = raw;
    // SAFETY: the caller transferred ownership of `raw` per this method's
    // contract.
    forward_map!(self, LinuxFile, |driver| unsafe {
      driver.file_from_raw(raw)
    })
  }

  fn file_readv_at<'a, B: IoVecBufMut>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = (&buf, off);
    forward_async_pair!(
      self,
      file,
      LinuxFile,
      |driver, file| driver.file_readv_at(file, buf, off),
      (Err(foreign_handle(TXT_FOREIGN_HANDLE)), buf)
    )
  }

  fn file_writev_at<'a, B: IoVecBuf>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = (&buf, off);
    forward_async_pair!(
      self,
      file,
      LinuxFile,
      |driver, file| driver.file_writev_at(file, buf, off),
      (Err(foreign_handle(TXT_FOREIGN_HANDLE)), buf)
    )
  }

  fn file_try_lock_range<'a>(
    &'a self,
    file: &'a Self::File,
    off: u64,
    len: u64,
    exclusive: bool,
  ) -> impl Future<Output = IoResult<bool>> + use<'a> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = (off, len, exclusive);
    forward_async_pair!(
      self,
      file,
      LinuxFile,
      |driver, file| driver.file_try_lock_range(file, off, len, exclusive),
      Err(foreign_handle(TXT_FOREIGN_HANDLE))
    )
  }

  fn file_unlock_range<'a>(
    &'a self,
    file: &'a Self::File,
    off: u64,
    len: u64,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = (off, len);
    forward_async_pair!(
      self,
      file,
      LinuxFile,
      |driver, file| driver.file_unlock_range(file, off, len),
      Err(foreign_handle(TXT_FOREIGN_HANDLE))
    )
  }

  fn fs_read_link<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<PathOwned>> + use<'a, 'b> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = &path;
    forward_async!(self, |driver| driver.fs_read_link(path))
  }

  fn fs_symlink<'a, 'b, 'c>(
    &'a self,
    src: PathView<'b>,
    dst: PathView<'c>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b, 'c> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = (&src, &dst);
    forward_async!(self, |driver| driver.fs_symlink(src, dst))
  }

  fn fs_hard_link<'a, 'b, 'c>(
    &'a self,
    src: PathView<'b>,
    dst: PathView<'c>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b, 'c> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = (&src, &dst);
    forward_async!(self, |driver| driver.fs_hard_link(src, dst))
  }

  fn fs_set_time<'a, 'b>(
    &'a self,
    path: PathView<'b>,
    atime_ns: Option<i64>,
    mtime_ns: Option<i64>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = (&path, atime_ns, mtime_ns);
    forward_async!(self, |driver| driver.fs_set_time(path, atime_ns, mtime_ns))
  }
}

impl FsBulkDirDriver for LinuxDriver {
  fn fs_read_dir_bulk<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<Vec<BulkDirEntry>>> + use<'a, 'b> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = &path;
    forward_async!(self, |driver| driver.fs_read_dir_bulk(path))
  }

  fn fs_volume_info<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<VolumeInfo>> + use<'a, 'b> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = &path;
    forward_async!(self, |driver| driver.fs_volume_info(path))
  }
}
