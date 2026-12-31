//! Open file handle with positional transfers and durability.

use alloc::{rc::Rc, vec::Vec};
use core::{
  fmt::{Debug, Formatter, Result as FmtResult},
  mem::ManuallyDrop,
  ptr,
};
#[cfg(all(feature = "std", unix))]
use std::os::fd::{AsRawFd, RawFd};

use hio_buf::{ReadAtRentExt, WriteAtRentExt};
use hio_trait::{
  Advise, AsDriverFile, AsyncReadAtRent, AsyncWriteAtRent, BufResult, FileStat, FsDriver,
  FsExtDriver, IoBuf, IoBufMut, IoResult, IoVecBuf, IoVecBufMut, SyncMode,
};
#[cfg(feature = "std")]
use hio_trait::{ErrorKind, IoError};

use crate::{
  op::{PathArg, read_to_end, read_to_end_with_stat, read_to_end_yielding_file},
  opt::OpenOpt,
};

/// One open file owned by a driver.
///
/// The wrapper keeps the driver alive beside the handle, so a positional
/// transfer never has to name the concrete driver. The handle lives in
/// [`ManuallyDrop`], so [`File::close`] moves it into an asynchronous release
/// while the destructor releases it synchronously on the calling thread through
/// [`FsDriver::file_drop`], which allocates nothing and needs no running core.
/// A live value therefore always owns a handle and no operation can observe a
/// released one.
pub struct File<D: FsDriver> {
  /// Driver that owns the handle.
  driver: Rc<D>,
  /// Handle, moved out by [`File::close`] or the destructor.
  raw: ManuallyDrop<D::File>,
}

impl<D: FsDriver> File<D> {
  /// Opens `path` for reading only.
  ///
  /// # Errors
  ///
  /// Returns the driver's failure unchanged.
  pub async fn open(driver: Rc<D>, path: impl PathArg) -> IoResult<Self> {
    OpenOpt::new(driver).read(true).open(path).await
  }

  /// Opens `path` for writing, creating and truncating it.
  ///
  /// # Errors
  ///
  /// Returns the driver's failure unchanged.
  pub async fn create(driver: Rc<D>, path: impl PathArg) -> IoResult<Self> {
    OpenOpt::new(driver)
      .write(true)
      .create(true)
      .truncate(true)
      .open(path)
      .await
  }

  /// Adopts `raw`, which `driver` already opened.
  #[inline]
  pub fn from_raw(driver: Rc<D>, raw: D::File) -> Self {
    Self {
      driver,
      raw: ManuallyDrop::new(raw),
    }
  }

  /// Driver that owns this handle.
  #[inline]
  pub fn driver(&self) -> &Rc<D> {
    &self.driver
  }

  /// Reads at `off`, returning how many bytes arrived.
  ///
  /// A buffer that lies entirely inside one registered fixed slot is submitted
  /// as a fixed transfer; every other buffer keeps the ordinary form.
  pub async fn read_at<B: IoBufMut>(&self, buf: B, off: u64) -> BufResult<usize, B> {
    AsyncReadAtRent::read_at(self, buf, off).await
  }

  /// Writes the initialized prefix of `buf` at `off`, returning how many bytes
  /// were accepted.
  ///
  /// A buffer that lies entirely inside one registered fixed slot is submitted
  /// as a fixed transfer; every other buffer keeps the ordinary form.
  pub async fn write_at<B: IoBuf>(&self, buf: B, off: u64) -> BufResult<usize, B> {
    AsyncWriteAtRent::write_at(self, buf, off).await
  }

  /// Reads until the whole capacity of `buf` is filled from `off`.
  ///
  /// Every iteration hands the driver a view of the untouched tail, so no byte
  /// is copied between buffers and a short transfer resumes where it stopped.
  ///
  /// # Errors
  ///
  /// Returns `ErrorKind::UnexpectedEof` when the file ends early, and any other
  /// driver failure beside the untouched or partly filled buffer.
  pub async fn read_exact_at<B: IoBufMut>(&self, buf: B, off: u64) -> BufResult<(), B> {
    ReadAtRentExt::read_exact_at(self, buf, off).await
  }

  /// Writes the whole initialized prefix of `buf` at `off`.
  ///
  /// Every iteration hands the driver a view of the bytes not accepted yet, so a
  /// short write resumes without copying.
  ///
  /// # Errors
  ///
  /// Returns a write-zero failure when the file accepts no byte, and any other
  /// driver failure beside the buffer.
  pub async fn write_all_at<B: IoBuf>(&self, buf: B, off: u64) -> BufResult<(), B> {
    WriteAtRentExt::write_all_at(self, buf, off).await
  }

  /// Reads from `off` to the end of the file into a fresh byte vector.
  ///
  /// The recorded size is only a capacity hint, bounded by `prealloc_max`: a
  /// file reporting a huge or unreliable size never reserves that much before
  /// the first read. A pseudo file such as `/proc` reports zero yet still
  /// yields bytes, and a regular file may grow while it is read, so positional
  /// reads are issued until the driver reports EOF instead of trusting the
  /// metadata length. Every read lands directly in the spare capacity of the
  /// vector, so the bytes are never copied a second time.
  ///
  /// # Errors
  ///
  /// Returns the metadata or read failure unchanged, `ErrorKind::InvalidData`
  /// when the size hint or the next chunk would exceed the vector limit, and
  /// `ErrorKind::OutOfMemory` when the buffer cannot be reserved.
  pub async fn read_to_end(&self, off: u64, prealloc_max: u64) -> IoResult<Vec<u8>> {
    read_to_end(self, off, prealloc_max).await
  }

  /// Reads from `off` to the end of the file, yielding once per chunk.
  ///
  /// A large load keeps the single-core loop responsive because every 64 KiB
  /// chunk returns to the executor before the next positional read is issued.
  ///
  /// # Errors
  ///
  /// Returns the metadata or read failure unchanged, `ErrorKind::InvalidData`
  /// when the size hint or the next chunk would exceed the vector limit, and
  /// `ErrorKind::OutOfMemory` when the buffer cannot be reserved.
  pub async fn read_to_end_yielding(&self, off: u64, prealloc_max: u64) -> IoResult<Vec<u8>> {
    read_to_end_yielding_file(self, off, prealloc_max).await
  }

  /// Reads from byte offset `off` to end-of-file and returns the file stat with
  /// the bytes read.
  ///
  /// Uses the same stat call for both preallocation and return metadata so
  /// callers inspecting `mtime`/`size` alongside content avoid an extra stat.
  #[inline]
  pub async fn read_to_end_with_stat(
    &self,
    off: u64,
    prealloc_max: u64,
  ) -> IoResult<(FileStat, Vec<u8>)> {
    read_to_end_with_stat(self, off, prealloc_max).await
  }

  /// Flushes file content without promising that metadata reached the device.
  ///
  /// # Errors
  ///
  /// Returns the driver's failure unchanged.
  pub async fn sync_data(&self) -> IoResult<()> {
    self.driver.file_sync(self.raw(), SyncMode::Data).await
  }

  /// Flushes content and metadata before returning.
  ///
  /// # Errors
  ///
  /// Returns the driver's failure unchanged.
  pub async fn sync_barrier(&self) -> IoResult<()> {
    self.driver.file_sync(self.raw(), SyncMode::Barrier).await
  }

  /// Flushes through the device write cache, the strictest of the three levels.
  ///
  /// # Errors
  ///
  /// Returns the driver's failure unchanged.
  pub async fn sync_all(&self) -> IoResult<()> {
    self.driver.file_sync(self.raw(), SyncMode::Full).await
  }

  /// Truncates or extends the file to `len` bytes.
  ///
  /// # Errors
  ///
  /// Returns the driver's failure unchanged.
  pub async fn set_len(&self, len: u64) -> IoResult<()> {
    self.driver.file_set_len(self.raw(), len).await
  }

  /// Reserves storage for `len` bytes from `off` without extending the file.
  ///
  /// # Errors
  ///
  /// Returns the driver's failure unchanged.
  pub async fn allocate(&self, off: u64, len: u64) -> IoResult<()> {
    self.driver.file_alloc(self.raw(), off, len).await
  }

  /// Preallocates and extends a file to at least `len` bytes.
  ///
  /// On Linux this reserves extents via `fallocate`, and on macOS/Windows it
  /// reserves blocks and extends the file size when smaller than `len`.
  pub async fn preallocate(&self, len: u64) -> IoResult<()> {
    if len == 0 {
      return Ok(());
    }
    let st = self.stat().await?;
    if st.size >= len {
      return Ok(());
    }
    self.allocate(0, len).await?;
    let after = self.stat().await?;
    if after.size < len {
      self.set_len(len).await?;
    }
    Ok(())
  }

  /// Applies an access pattern hint to `len` bytes from `off`.
  ///
  /// # Errors
  ///
  /// Returns the driver's failure unchanged.
  pub async fn advise(&self, off: u64, len: u64, mode: Advise) -> IoResult<()> {
    self.driver.file_advise(self.raw(), off, len, mode).await
  }

  /// Metadata of the open file.
  ///
  /// # Errors
  ///
  /// Returns the driver's failure unchanged.
  pub async fn stat(&self) -> IoResult<FileStat> {
    self.driver.file_stat(self.raw()).await
  }

  /// Releases the handle and waits for the release to complete.
  ///
  /// This is the asynchronous track: it drives [`FsDriver::file_close`] on the
  /// owning core, so use it when the completion or its error matters. Dropping
  /// the value instead releases synchronously through [`FsDriver::file_drop`].
  ///
  /// # Errors
  ///
  /// Returns the driver's failure unchanged.
  pub async fn close(self) -> IoResult<()> {
    // Wrapping the value keeps its destructor from running, so each field is
    // moved out exactly once below.
    let mut this = ManuallyDrop::new(self);
    // SAFETY: `driver` is a plain field of the leaked value and is not read
    // through `this` again.
    let driver = unsafe { ptr::read(&raw const this.driver) };
    // SAFETY: the constructor stored a live handle, `close` consumes the value,
    // and the destructor is suppressed for the wrapped value.
    let raw = unsafe { ManuallyDrop::take(&mut this.raw) };
    driver.file_close(raw).await
  }

  /// Borrows the owned handle.
  #[inline]
  fn raw(&self) -> &D::File {
    &self.raw
  }
}

impl<D: FsExtDriver> File<D> {
  /// Scatter-gather positional read into `buf` at `off`, returning bytes filled.
  pub async fn readv_at<B: IoVecBufMut>(&self, buf: B, off: u64) -> BufResult<usize, B> {
    self.driver.file_readv_at(self.raw(), buf, off).await
  }

  /// Scatter-gather positional write from `buf` at `off`, returning bytes accepted.
  pub async fn writev_at<B: IoVecBuf>(&self, buf: B, off: u64) -> BufResult<usize, B> {
    self.driver.file_writev_at(self.raw(), buf, off).await
  }
}

/// Names the handle without requiring the backend handle to be printable.
impl<D: FsDriver> Debug for File<D> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("File").finish()
  }
}

impl<D: FsDriver> Drop for File<D> {
  fn drop(&mut self) {
    // SAFETY: the destructor runs at most once and `close` consumes the value
    // before it can be dropped, so the handle is still present here.
    let raw = unsafe { ManuallyDrop::take(&mut self.raw) };
    // Release on the calling thread: no boxed task, no queue entry and no
    // running core required.
    self.driver.file_drop(raw);
  }
}

impl<D: FsDriver> AsyncReadAtRent for File<D> {
  async fn read_at<B: IoBufMut>(&self, buf: B, off: u64) -> BufResult<usize, B> {
    self.driver.file_read_at(self.raw(), buf, off).await
  }
}

impl<D: FsDriver> AsyncWriteAtRent for File<D> {
  async fn write_at<B: IoBuf>(&self, buf: B, off: u64) -> BufResult<usize, B> {
    self.driver.file_write_at(self.raw(), buf, off).await
  }
}

impl<D: FsDriver> AsDriverFile<D> for File<D> {
  #[inline]
  fn driver(&self) -> &Rc<D> {
    &self.driver
  }

  #[inline]
  fn driver_file(&self) -> &D::File {
    self.raw()
  }
}

#[cfg(feature = "std")]
impl<D: FsDriver> File<D> {
  /// Queries the usable capacity in bytes (`BLKGETSIZE64` on Linux block devices,
  /// asynchronous `stat` size on regular files).
  pub async fn block_size_byte(&self) -> IoResult<u64> {
    self.driver.file_block_size_byte(self.raw()).await
  }

  /// Queries the logical sector size in bytes (`BLKSSZGET` on Linux block devices,
  /// the driver's default sector size on regular files and non-Linux hosts).
  pub async fn logical_sector_byte(&self) -> IoResult<u32> {
    self.driver.file_logical_sector_byte(self.raw()).await
  }

  /// Discards or punches a hole over `[offset, offset + len)`.
  ///
  /// Returns [`ErrorKind::Unsupported`] explicitly on platforms without
  /// `BLKDISCARD` / `FALLOC_FL_PUNCH_HOLE`.
  pub async fn discard_range(&self, offset: u64, len: u64) -> IoResult<()> {
    if len == 0 {
      return Ok(());
    }
    if offset.checked_add(len).is_none() {
      return Err(IoError::new(ErrorKind::InvalidInput));
    }
    self
      .driver
      .file_discard_range(self.raw(), offset, len)
      .await
  }
}

#[cfg(all(feature = "std", unix))]
impl<D: FsDriver> AsRawFd for File<D>
where
  D::File: AsRawFd,
{
  #[inline]
  fn as_raw_fd(&self) -> RawFd {
    AsRawFd::as_raw_fd(&*self.raw)
  }
}
