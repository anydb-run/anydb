//! Direct-I/O partition spill file keeping one persistent open handle.
//!
//! [`SpillFile`] opens a single file with `O_DIRECT` once so a completion
//! backend such as `io_uring` registers it in its fixed-descriptor table for
//! the lifetime of the partition. Sequential aligned appends return a
//! [`SpillRange`] handle, and random positional reads load that range straight
//! into a caller-supplied aligned buffer (such as a borrowed
//! [`crate::FixedBuf`]) with strict alignment and bounds checks and no hidden
//! buffered fallback.

use alloc::rc::Rc;
use core::fmt::{Debug, Formatter, Result as FmtResult};

use hio_buf::{Slice, io_align};
use hio_trait::{BufResult, ErrorKind, FsDriver, IoBuf, IoBufMut, IoError, IoResult};

use crate::{error::FsError, file::File, op::PathArg, opt::OpenOpt};

/// Maximum signed file offset accepted by POSIX and `io_uring`.
const MAX_OFF: u64 = i64::MAX as u64;

/// Error text when an append or read length is zero.
const TXT_EMPTY_RANGE: &str = "spill transfer length must be non-zero";

/// Error text when a buffer address is not aligned to the spill alignment.
const TXT_UNALIGNED_BUF: &str = "spill buffer address must be aligned to the spill alignment";

/// Error text when a length or offset is not aligned to the spill alignment.
const TXT_UNALIGNED_SPAN: &str = "spill offset and length must be multiples of the spill alignment";

/// Error text when an offset and length overflow `i64::MAX`.
const TXT_OFFSET_OVERFLOW: &str = "spill range exceeds maximum file offset";

/// Error text when a read range extends past the committed spill length.
const TXT_OUT_OF_BOUNDS: &str = "spill read range exceeds written file length";

/// Error text when a read destination buffer is smaller than the range length.
const TXT_BUF_TOO_SMALL: &str = "spill destination buffer is smaller than the requested range";

/// Aligned byte range written to a [`SpillFile`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SpillRange {
  /// Aligned byte offset from the start of the spill file.
  pub off: u64,
  /// Aligned byte length written at `off`.
  pub len: u64,
}

impl SpillRange {
  /// End byte offset (`off + len`) of this range.
  #[inline]
  pub const fn end(self) -> u64 {
    self.off + self.len
  }

  /// Whether this range spans zero bytes.
  #[inline]
  pub const fn is_empty(self) -> bool {
    self.len == 0
  }
}

/// Partition spill file opened once with `O_DIRECT` for aligned sequential
/// appends and random positional reads.
///
/// The wrapped [`File`] stays open for the lifetime of this handle, so backends
/// with a fixed-descriptor table (`io_uring`) reuse the same fixed slot across
/// every transfer instead of reopening per spill run.
pub struct SpillFile<D: FsDriver> {
  file: File<D>,
  align: usize,
  len: u64,
}

impl<D: FsDriver> Debug for SpillFile<D> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("SpillFile")
      .field("align", &self.align)
      .field("len", &self.len)
      .finish()
  }
}

impl<D: FsDriver> SpillFile<D> {
  /// Creates and truncates a spill file at `path` using `O_DIRECT` and
  /// [`io_align`] alignment.
  ///
  /// # Errors
  ///
  /// Returns the driver's open failure unchanged if `O_DIRECT` or path creation
  /// is rejected.
  pub async fn create(driver: Rc<D>, path: impl PathArg) -> IoResult<Self> {
    Self::create_with_align(driver, path, io_align()).await
  }

  /// Creates and truncates a spill file at `path` using `O_DIRECT` and an
  /// explicit power-of-two `align` of at least [`io_align`].
  ///
  /// # Errors
  ///
  /// Returns [`FsError::InvalidSectorSize`] (mapped to `InvalidInput`) when
  /// `align` is invalid, or the driver's open failure unchanged.
  pub async fn create_with_align(
    driver: Rc<D>,
    path: impl PathArg,
    align: usize,
  ) -> IoResult<Self> {
    validate_align(align)?;
    let file = OpenOpt::new(driver)
      .read(true)
      .write(true)
      .create(true)
      .truncate(true)
      .direct(true)
      .open(path)
      .await?;
    Ok(Self {
      file,
      align,
      len: 0,
    })
  }

  /// Opens an existing spill file at `path` using `O_DIRECT` and [`io_align`]
  /// alignment without truncating it.
  ///
  /// # Errors
  ///
  /// Returns `ErrorKind::InvalidData` if the existing file size is not aligned
  /// or exceeds `i64::MAX`, or the driver's open/stat failure unchanged.
  pub async fn open(driver: Rc<D>, path: impl PathArg) -> IoResult<Self> {
    Self::open_with_align(driver, path, io_align()).await
  }

  /// Opens an existing spill file at `path` using `O_DIRECT` and an explicit
  /// power-of-two `align` of at least [`io_align`].
  ///
  /// # Errors
  ///
  /// Returns `ErrorKind::InvalidInput` for an invalid `align`,
  /// `ErrorKind::InvalidData` for an unaligned or oversized file length, or the
  /// driver's open/stat failure unchanged.
  pub async fn open_with_align(driver: Rc<D>, path: impl PathArg, align: usize) -> IoResult<Self> {
    validate_align(align)?;
    let file = OpenOpt::new(driver)
      .read(true)
      .write(true)
      .direct(true)
      .open(path)
      .await?;
    let stat = file.stat().await?;
    if stat.size > MAX_OFF || !stat.size.is_multiple_of(align as u64) {
      return Err(IoError::new(ErrorKind::InvalidData));
    }
    Ok(Self {
      file,
      align,
      len: stat.size,
    })
  }

  /// Required alignment in bytes for buffer addresses, offsets and lengths.
  #[inline]
  pub fn align(&self) -> usize {
    self.align
  }

  /// Committed byte length of the spill file (also the next append offset).
  #[inline]
  pub fn len(&self) -> u64 {
    self.len
  }

  /// Whether no bytes have been committed yet.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.len == 0
  }

  /// Borrows the underlying persistent [`File`] handle.
  #[inline]
  pub fn file(&self) -> &File<D> {
    &self.file
  }

  /// Consumes this wrapper and returns the underlying [`File`] handle.
  #[inline]
  pub fn into_inner(self) -> File<D> {
    self.file
  }

  /// Appends an aligned, non-empty buffer at the current end of the spill file.
  ///
  /// Passing a borrowed [`crate::FixedBuf`] (or a [`Slice`] inside one) submits
  /// a fixed-buffer transfer automatically on backends that support it.
  ///
  /// On failure the committed length is left unchanged; the caller should treat
  /// bytes past [`Self::len`] as uncommitted.
  ///
  /// # Errors
  ///
  /// Returns `ErrorKind::InvalidInput` without issuing I/O if `buf` is empty,
  /// its address or length is unaligned, or the resulting offset exceeds
  /// `i64::MAX`. Otherwise forwards the driver's write failure unchanged.
  pub async fn append<B: IoBuf>(&mut self, buf: B) -> BufResult<SpillRange, B> {
    let byte_len = buf.buf_len();
    let ptr_addr = buf.buf_ptr().addr();
    let off = self.len;
    let end = match validate_append(self.align, off, ptr_addr, byte_len) {
      Ok(end) => end,
      Err(err) => return (Err(err), buf),
    };
    let (res, buf) = self.file.write_all_at(buf, off).await;
    match res {
      Ok(()) => {
        self.len = end;
        (
          Ok(SpillRange {
            off,
            len: byte_len as u64,
          }),
          buf,
        )
      }
      Err(err) => (Err(err), buf),
    }
  }

  /// Reads an entire [`SpillRange`] directly into `buf` at its exact offset.
  ///
  /// When `buf` has more capacity than `range.len`, the read is narrowed with a
  /// [`Slice`] view covering `0..range.len`, keeping fixed-buffer eligibility
  /// and avoiding any extra copy.
  ///
  /// # Errors
  ///
  /// Returns `ErrorKind::InvalidInput` without issuing I/O if `range` is empty,
  /// unaligned, overflows `i64::MAX`, extends past [`Self::len`], or if `buf`
  /// is unaligned or smaller than `range.len`. Otherwise forwards the driver's
  /// read failure (including `ErrorKind::UnexpectedEof`) unchanged.
  pub async fn read_range<B: IoBufMut>(&self, range: SpillRange, mut buf: B) -> BufResult<(), B> {
    let ptr_addr = buf.buf_mut_ptr().addr();
    let cap = buf.buf_cap();
    let want = match validate_read(self.align, self.len, range, ptr_addr, cap) {
      Ok(want) => want,
      Err(err) => return (Err(err), buf),
    };
    if cap == want {
      return self.file.read_exact_at(buf, range.off).await;
    }
    let view = match Slice::new_mut_keep(buf, 0, want) {
      Ok(view) => view,
      Err((err, buf)) => return (Err(err.into()), buf),
    };
    let (res, view) = self.file.read_exact_at(view, range.off).await;
    (res, view.into_inner())
  }

  /// Reserves aligned backing space for `len` bytes starting at `off` without
  /// extending the committed logical length.
  ///
  /// # Errors
  ///
  /// Returns `ErrorKind::InvalidInput` if `off` or `len` is unaligned or
  /// overflows `i64::MAX`, or forwards the driver failure unchanged.
  pub async fn allocate(&self, off: u64, len: u64) -> IoResult<()> {
    let align = self.align as u64;
    if !off.is_multiple_of(align) || !len.is_multiple_of(align) {
      return Err(IoError::invalid_input(TXT_UNALIGNED_SPAN));
    }
    if off.checked_add(len).is_none_or(|end| end > MAX_OFF) {
      return Err(IoError::invalid_input(TXT_OFFSET_OVERFLOW));
    }
    self.file.allocate(off, len).await
  }

  /// Flushes spill data without requiring full metadata sync.
  pub async fn sync_data(&self) -> IoResult<()> {
    self.file.sync_data().await
  }

  /// Flushes spill data and metadata through the device cache.
  pub async fn sync_all(&self) -> IoResult<()> {
    self.file.sync_all().await
  }

  /// Closes the persistent spill handle asynchronously.
  pub async fn close(self) -> IoResult<()> {
    self.file.close().await
  }
}

/// Validates that `align` is a power of two at least [`io_align`].
#[inline]
fn validate_align(align: usize) -> IoResult<()> {
  if !align.is_power_of_two() || align < io_align() {
    return Err(FsError::InvalidSectorSize(align).into());
  }
  Ok(())
}

/// Validates one sequential append request and returns the new file length.
#[inline]
fn validate_append(align: usize, off: u64, ptr_addr: usize, len: usize) -> IoResult<u64> {
  if len == 0 {
    return Err(IoError::invalid_input(TXT_EMPTY_RANGE));
  }
  if !ptr_addr.is_multiple_of(align) {
    return Err(IoError::invalid_input(TXT_UNALIGNED_BUF));
  }
  let align_u64 = align as u64;
  if !off.is_multiple_of(align_u64) || !len.is_multiple_of(align) {
    return Err(IoError::invalid_input(TXT_UNALIGNED_SPAN));
  }
  let end = off
    .checked_add(len as u64)
    .filter(|&end| end <= MAX_OFF)
    .ok_or_else(|| IoError::invalid_input(TXT_OFFSET_OVERFLOW))?;
  Ok(end)
}

/// Validates one positional read request and returns the byte count as `usize`.
#[inline]
fn validate_read(
  align: usize,
  file_len: u64,
  range: SpillRange,
  ptr_addr: usize,
  buf_cap: usize,
) -> IoResult<usize> {
  if range.len == 0 {
    return Err(IoError::invalid_input(TXT_EMPTY_RANGE));
  }
  if !ptr_addr.is_multiple_of(align) {
    return Err(IoError::invalid_input(TXT_UNALIGNED_BUF));
  }
  let align_u64 = align as u64;
  if !range.off.is_multiple_of(align_u64) || !range.len.is_multiple_of(align_u64) {
    return Err(IoError::invalid_input(TXT_UNALIGNED_SPAN));
  }
  let end = range
    .off
    .checked_add(range.len)
    .filter(|&end| end <= MAX_OFF)
    .ok_or_else(|| IoError::invalid_input(TXT_OFFSET_OVERFLOW))?;
  if end > file_len {
    return Err(IoError::invalid_input(TXT_OUT_OF_BOUNDS));
  }
  let want = usize::try_from(range.len).map_err(|_| IoError::invalid_input(TXT_BUF_TOO_SMALL))?;
  if buf_cap < want {
    return Err(IoError::invalid_input(TXT_BUF_TOO_SMALL));
  }
  Ok(want)
}
