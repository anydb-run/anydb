//! Free file-system operations over one driver.
//!
//! Every function is a thin asynchronous wrapper: it names the driver, the path
//! and nothing else, so a caller that only needs one operation does not build a
//! [`crate::File`] or a [`crate::OpenOpt`] by hand. [`read`] and [`write`] take
//! the driver by handle because they open a [`crate::File`] of their own; every
//! other operation only borrows the driver.
//!
//! The hosted build accepts any `AsRef<Path>` as before, while a bare-metal
//! build accepts the borrowed representations of [`hio_trait::IntoPathView`].
//! [`PathArg`] wraps both and hands every operation one [`PathView`], so each
//! operation has a single body instead of one per build.

use alloc::{rc::Rc, vec::Vec};
use core::{
  mem::{ManuallyDrop, MaybeUninit},
  ptr::NonNull,
  slice::{from_raw_parts, from_raw_parts_mut},
};
#[cfg(feature = "std")]
use std::{ffi::OsString, path::Path};

use hio_trait::{
  DirEntry, ErrorKind, FileStat, FsBulkDirDriver, FsDriver, IntoPathView, IoBuf, IoBufMut, IoError,
  IoResult, PathOwned, PathView, SetLen, VolumeInfo, yield_once,
};

pub use crate::atomic::{
  AtomicWrite, SyncMode, write_atomic, write_atomic_owned, write_atomic_stream_with,
  write_atomic_with,
};
use crate::{buf_io::retry_buf, file::File};

/// Path argument accepted by the free file operations.
///
/// The hosted build accepts any `AsRef<Path>`, while a bare-metal build accepts
/// the borrowed representations of [`IntoPathView`]. Both hand the operation one
/// [`PathView`], so every operation has a single body instead of one per build.
pub trait PathArg {
  /// Borrows the value as a portable byte path.
  fn as_path_view(&self) -> PathView<'_>;
}

#[cfg(feature = "std")]
impl<T: AsRef<Path> + ?Sized> PathArg for T {
  #[inline]
  fn as_path_view(&self) -> PathView<'_> {
    self.as_ref().into_path_view()
  }
}

#[cfg(not(feature = "std"))]
impl<'a, T: ?Sized> PathArg for &'a T
where
  &'a T: IntoPathView<'a>,
{
  #[inline]
  fn as_path_view(&self) -> PathView<'_> {
    (*self).into_path_view()
  }
}

#[cfg(not(feature = "std"))]
impl<'a> PathArg for PathView<'a> {
  #[inline]
  fn as_path_view(&self) -> PathView<'_> {
    *self
  }
}

/// Bytes transferred by one positional read of [`read`].
const READ_CHUNK: usize = 64 * 1024;
/// Largest capacity [`read`] reserves before the first read.
///
/// A sparse or lying file reports its apparent size; reserving all of it could
/// abort the process on a 100 GiB hole. Growth past the bound follows the
/// chunked reservation of the loop.
const READ_PREALLOC_MAX: u64 = 8 * 1024 * 1024;

/// Largest capacity a `Vec<u8>` can hold; one byte more panics.
const VEC_MAX: usize = isize::MAX as usize;

/// Capacity after one more [`READ_CHUNK`] from `len`.
///
/// A caller growing a buffer must check this before it reserves, because `Vec`
/// panics past [`VEC_MAX`] instead of returning an error. A length that cannot
/// grow by one more chunk is rejected as `InvalidData`; at [`VEC_MAX`] the
/// caller probes for EOF first, since a file that ends exactly there fits.
fn cap_after(len: usize) -> IoResult<usize> {
  len
    .checked_add(READ_CHUNK)
    .filter(|&cap| cap <= VEC_MAX)
    .ok_or_else(|| IoError::new(ErrorKind::InvalidData))
}

/// Reports a failed buffer reservation as `OutOfMemory`.
fn oom() -> IoError {
  IoError::new(ErrorKind::OutOfMemory)
}

/// Rental window over part of the spare capacity of one `Vec<u8>`.
///
/// The window hands the driver the untouched tail of the allocation, and the
/// byte count the driver publishes through [`SetLen`] grows the visible prefix
/// in place, so a whole-file read neither zeroes a chunk first nor copies the
/// bytes a second time.
struct SpareWindow {
  /// Base address of the whole vector allocation.
  head: NonNull<u8>,
  /// Initialized prefix of the allocation, grown by the driver's `set_len`.
  len: usize,
  /// Whole capacity of the allocation.
  cap: usize,
  /// End of the offered window, inside `len..cap`.
  win: usize,
}

impl SpareWindow {
  /// Splits `out` into a window over `out.len()..win` of its spare capacity.
  ///
  /// `win` must lie between the length and the capacity of `out`.
  fn new(out: Vec<u8>, win: usize) -> Self {
    debug_assert!(out.len() <= win && win <= out.capacity());
    let len = out.len();
    let ((head, _, cap), ..) = out.into_raw_mut();
    Self {
      head,
      len,
      cap,
      win,
    }
  }

  /// Rebuilds the vector, keeping the bytes the driver published in the window.
  fn into_vec(self) -> Vec<u8> {
    // The allocation moves into the vector, so the drop must not run as well.
    let this = ManuallyDrop::new(self);
    // SAFETY: `head` is the un-restored token `Self::new` obtained from one live
    // `Vec`, and the driver only advanced `len` inside `cap`.
    unsafe { Vec::from_raw_parts(this.head.as_ptr(), this.len, this.cap) }
  }
}

impl Drop for SpareWindow {
  fn drop(&mut self) {
    // A cancelled read drops the window before `into_vec` restores it, so the
    // allocation has to be released here instead of leaking with the token.
    // The reservation behind every window is at least one chunk, so the token
    // always owns a live allocation.
    // SAFETY: the token still owns the allocation `Self::new` split from one
    // live `Vec`, and `len` never exceeds `cap`.
    unsafe {
      drop(Vec::from_raw_parts(self.head.as_ptr(), self.len, self.cap));
    }
  }
}

// SAFETY: the token owns the whole allocation, the data address never changes
// while the value is alive, and `from_raw` rebuilds the window from exactly that
// token.
unsafe impl IoBuf for SpareWindow {
  type Raw = Self;

  #[inline]
  fn as_init(&self) -> &[u8] {
    // The window starts where `as_uninit` and `into_raw_mut` start, so a driver
    // that derives the base from this empty slice lands on the same address.
    // SAFETY: `len` stays inside the allocation of `cap` bytes.
    unsafe { from_raw_parts(self.head.as_ptr().add(self.len), 0) }
  }

  #[inline]
  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    // SAFETY: `len` stays inside the allocation.
    let ptr = unsafe { self.head.as_ptr().add(self.len) };
    (self, ptr, 0)
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn from_raw(raw: Self::Raw) -> Self {
    raw
  }
}

// SAFETY: the driver may advance any prefix length of the window, and the bytes
// below the resulting owner length were initialized by the completed read.
unsafe impl SetLen for SpareWindow {
  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn set_len(&mut self, len: usize) {
    debug_assert!(len <= self.win - self.len, "length exceeds the window");
    // The count is relative to the window start, so it grows the owner prefix.
    self.len += len;
  }
}

// SAFETY: `as_uninit` exposes exactly the window `len..win` as writable
// capacity, the capacity never changes address, and `into_raw_mut` moves the
// whole owner into the token.
unsafe impl IoBufMut for SpareWindow {
  /// # Safety
  /// The visible prefix must stay initialized until the next `set_len` or
  /// `into_raw_mut`.
  #[inline]
  unsafe fn as_uninit(&mut self) -> &mut [MaybeUninit<u8>] {
    // SAFETY: `head` owns `cap` writable bytes and `len..win` stays inside them.
    unsafe {
      from_raw_parts_mut(
        self.head.as_ptr().add(self.len).cast::<MaybeUninit<u8>>(),
        self.win - self.len,
      )
    }
  }

  #[inline]
  fn buf_cap(&self) -> usize {
    self.win - self.len
  }

  #[inline]
  fn into_raw_mut(self) -> (Self::Raw, *mut u8, usize) {
    // SAFETY: `len` stays inside the allocation, so the advanced address is
    // valid for the whole window `len..win`.
    let ptr = unsafe { self.head.as_ptr().add(self.len) };
    let tail = self.win - self.len;
    (self, ptr, tail)
  }
}

/// Reads from `off` to the end of `file` into a fresh byte vector, returning
/// both the fetched file metadata and the read bytes.
///
/// The recorded size is only a capacity hint, bounded by `prealloc_max`: a file
/// reporting a huge or unreliable size never reserves that much before the first
/// read, and growth past the bound follows the chunked reservation of the loop.
/// A pseudo file such as `/proc` reports zero yet still yields bytes, and a
/// regular file may grow while it is read, so the loop keeps issuing positional
/// reads until the driver reports EOF instead of trusting the metadata length.
///
/// # Errors
///
/// Returns the metadata or read failure unchanged, `ErrorKind::InvalidData`
/// when the size hint or the next chunk would exceed the vector limit, and
/// `ErrorKind::OutOfMemory` when the buffer cannot be reserved.
pub(crate) async fn read_to_end_with_stat<D: FsDriver>(
  file: &File<D>,
  off: u64,
  prealloc_max: u64,
) -> IoResult<(FileStat, Vec<u8>)> {
  read_to_end_with_stat_impl(file, off, prealloc_max, false).await
}

/// Reads from `off` to EOF, optionally yielding once per chunk.
async fn read_to_end_with_stat_impl<D: FsDriver>(
  file: &File<D>,
  off: u64,
  prealloc_max: u64,
  yield_each: bool,
) -> IoResult<(FileStat, Vec<u8>)> {
  let stat = file.stat().await?;
  let hint = usize::try_from(stat.size.saturating_sub(off).min(prealloc_max))
    .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
  // The recorded size plus one window: every read below finds spare capacity to
  // land in, so the file is filled in place instead of being copied twice. The
  // reservation is fallible, so a lying size fails instead of aborting.
  let mut out = Vec::new();
  out.try_reserve_exact(cap_after(hint)?).map_err(|_| oom())?;
  let mut off = off;
  loop {
    if out.len() == out.capacity() {
      // A vector at the hard limit cannot grow. Probe one byte so a file that
      // ends exactly at `VEC_MAX` reads as EOF instead of `InvalidData`.
      if out.len() == VEC_MAX {
        let (read, _probe) = file.read_at(Vec::with_capacity(1), off).await;
        return match read {
          Ok(0) => Ok((stat, out)),
          Ok(_) => Err(IoError::new(ErrorKind::InvalidData)),
          Err(err) if err.kind() == ErrorKind::Interrupted => continue,
          Err(err) => Err(err),
        };
      }
      // Check the limit before growing; `reserve` would panic past `VEC_MAX`.
      cap_after(out.len())?;
      out.try_reserve(READ_CHUNK).map_err(|_| oom())?;
    }
    // One bounded window keeps every kernel call at `READ_CHUNK` even when the
    // reservation holds several windows.
    let win = out.len() + READ_CHUNK.min(out.capacity() - out.len());
    // An interrupted read accepted no byte, so the helper retries the same
    // window instead of reserving another one.
    let (step, back) = retry_buf(
      async |window| file.read_at(window, off).await,
      SpareWindow::new(out, win),
    )
    .await;
    out = back.into_vec();
    match step {
      Ok(0) => return Ok((stat, out)),
      Ok(cnt) => {
        off += cnt as u64;
        if yield_each {
          yield_once().await;
        }
      }
      Err(err) => return Err(err),
    }
  }
}

/// Reads from `off` through EOF using one bounded capacity hint.
pub(crate) async fn read_to_end<D: FsDriver>(
  file: &File<D>,
  off: u64,
  prealloc_max: u64,
) -> IoResult<Vec<u8>> {
  let (_, out) = read_to_end_with_stat(file, off, prealloc_max).await?;
  Ok(out)
}

/// Reads from `off` through EOF while yielding once per chunk.
pub(crate) async fn read_to_end_yielding_file<D: FsDriver>(
  file: &File<D>,
  off: u64,
  prealloc_max: u64,
) -> IoResult<Vec<u8>> {
  let (_, out) = read_to_end_with_stat_impl(file, off, prealloc_max, true).await?;
  Ok(out)
}

/// Reads the whole file at `path` into a fresh byte vector.
///
/// The recorded size is only a capacity hint. A pseudo file such as `/proc`
/// reports zero yet still yields bytes, and a regular file may grow while it is
/// read, so the loop keeps issuing positional reads until the driver reports
/// EOF instead of trusting the metadata length. The first reservation is bounded
/// by 8 MiB; a larger file grows in 64 KiB chunks.
///
/// # Errors
///
/// Returns the open or read failure unchanged, `ErrorKind::InvalidData` when
/// the file does not fit the vector, and `ErrorKind::OutOfMemory` when the
/// buffer cannot be reserved. Releasing the read-only handle never changes the
/// result, so a failed close cannot discard read bytes.
pub async fn read<D: FsDriver>(driver: &Rc<D>, path: impl PathArg) -> IoResult<Vec<u8>> {
  let file = File::open(Rc::clone(driver), path).await?;
  // The handle releases synchronously through `Drop`; the read outcome stands.
  read_to_end(&file, 0, READ_PREALLOC_MAX).await
}

/// Reads the whole file at `path` while yielding between 64 KiB chunks.
///
/// The yielded read keeps a large spill or snapshot load from monopolizing a
/// single-core loop when every positional read completes inline.
///
/// # Errors
///
/// Returns the open or read failure unchanged, `ErrorKind::InvalidData` when
/// the file does not fit the vector, and `ErrorKind::OutOfMemory` when the
/// buffer cannot be reserved.
pub async fn read_to_end_yielding<D: FsDriver>(
  driver: &Rc<D>,
  path: impl PathArg,
) -> IoResult<Vec<u8>> {
  let file = File::open(Rc::clone(driver), path).await?;
  read_to_end_yielding_file(&file, 0, READ_PREALLOC_MAX).await
}

/// Replaces the whole file at `path` with `data`.
///
/// # Errors
///
/// Returns the open, write or close failure unchanged.
pub async fn write<D: FsDriver>(driver: &Rc<D>, path: impl PathArg, data: &[u8]) -> IoResult<()> {
  write_owned(driver, path, data.to_vec()).await
}

/// Replaces the whole file at `path` with an owned buffer without copying.
///
/// # Errors
///
/// Returns the open, write or close failure unchanged.
pub async fn write_owned<D: FsDriver, B: IoBuf>(
  driver: &Rc<D>,
  path: impl PathArg,
  data: B,
) -> IoResult<()> {
  let file = File::create(Rc::clone(driver), path).await?;
  let (res, _buf) = file.write_all_at(data, 0).await;
  let closed = file.close().await;
  res?;
  closed
}

/// Metadata of `path`, without opening it as a file.
///
/// # Errors
///
/// Returns the driver's failure unchanged.
pub async fn metadata<D: FsDriver>(driver: &D, path: impl PathArg) -> IoResult<FileStat> {
  driver.fs_stat(path.as_path_view()).await
}

/// Queries case sensitivity and space capacity of the volume hosting `path`.
///
/// # Errors
///
/// Returns the driver's failure unchanged.
pub async fn volume_info<D: FsBulkDirDriver>(
  driver: &D,
  path: impl PathArg,
) -> IoResult<VolumeInfo> {
  driver.fs_volume_info(path.as_path_view()).await
}

/// Creates one directory.
///
/// # Errors
///
/// Returns the driver's failure unchanged.
pub async fn create_dir<D: FsDriver>(driver: &D, path: impl PathArg) -> IoResult<()> {
  driver.fs_mkdir(path.as_path_view()).await
}

/// Creates a directory together with every missing parent.
///
/// # Errors
///
/// Returns the driver's failure unchanged.
pub async fn create_dir_all<D: FsDriver>(driver: &D, path: impl PathArg) -> IoResult<()> {
  driver.fs_mkdir_all(path.as_path_view()).await
}

/// Removes one file.
///
/// # Errors
///
/// Returns the driver's failure unchanged.
pub async fn remove_file<D: FsDriver>(driver: &D, path: impl PathArg) -> IoResult<()> {
  driver.fs_unlink(path.as_path_view()).await
}

/// Removes one file, treating an already absent entry as success.
///
/// # Errors
///
/// Returns any driver failure beside [`ErrorKind::NotFound`] unchanged.
pub async fn remove_file_if_exists<D: FsDriver>(driver: &D, path: impl PathArg) -> IoResult<()> {
  match driver.fs_unlink(path.as_path_view()).await {
    Ok(()) => Ok(()),
    Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
    Err(err) => Err(err),
  }
}

/// Removes one empty directory.
///
/// # Errors
///
/// Returns the driver's failure unchanged.
pub async fn remove_dir<D: FsDriver>(driver: &D, path: impl PathArg) -> IoResult<()> {
  driver.fs_rmdir(path.as_path_view()).await
}

/// Renames `src` to `dst`, replacing an existing target.
///
/// # Errors
///
/// Returns the driver's failure unchanged.
pub async fn rename<D: FsDriver>(driver: &D, src: impl PathArg, dst: impl PathArg) -> IoResult<()> {
  driver
    .fs_rename(src.as_path_view(), dst.as_path_view())
    .await
}

/// Flushes a directory entry so a creation or rename survives a crash.
///
/// # Errors
///
/// Returns the driver's failure unchanged.
pub async fn sync_dir<D: FsDriver>(driver: &D, path: impl PathArg) -> IoResult<()> {
  driver.fs_sync_dir(path.as_path_view()).await
}

/// Lists `path` in the order the backend returns entries.
///
/// # Errors
///
/// Returns the driver's failure unchanged.
pub async fn read_dir<D: FsDriver>(driver: &D, path: impl PathArg) -> IoResult<Vec<DirEntry>> {
  driver.fs_read_dir(path.as_path_view()).await
}

/// Turns one listed file name into the item the caller asked for.
///
/// A std caller wants an `OsString`, while a bare-metal caller keeps the
/// portable [`PathOwned`]. Mapping during the listing itself avoids building an
/// intermediate vector only to convert it.
trait FileName {
  /// Wraps `name` as the caller's item type.
  fn from_name(name: PathOwned) -> Self;
}

impl FileName for PathOwned {
  #[inline]
  fn from_name(name: PathOwned) -> Self {
    name
  }
}

#[cfg(feature = "std")]
impl FileName for OsString {
  #[inline]
  fn from_name(name: PathOwned) -> Self {
    #[cfg(unix)]
    {
      use std::os::unix::ffi::OsStringExt;
      // The portable path stores the same raw bytes an `OsString` holds on
      // Unix, so the allocation moves into the result without copying.
      OsString::from_vec(name.into_vec())
    }
    #[cfg(not(unix))]
    {
      name.to_path_buf().into_os_string()
    }
  }
}

/// Names of the regular files directly inside `path`.
///
/// Directory entries are skipped, so a caller that only wants the files of a
/// tree does not filter the full listing itself.
///
/// # Errors
///
/// Returns the driver's failure unchanged.
#[cfg(feature = "std")]
pub async fn list_file_li<D: FsDriver>(driver: &D, path: impl PathArg) -> IoResult<Vec<OsString>> {
  list_file_view(driver, path.as_path_view()).await
}

/// Names of the regular files directly inside `path`.
///
/// Directory entries are skipped, so a caller that only wants the files of a
/// tree does not filter the full listing itself. Without the standard path
/// type the names come back as portable [`PathOwned`] values.
///
/// # Errors
///
/// Returns the driver's failure unchanged.
#[cfg(not(feature = "std"))]
pub async fn list_file_li<D: FsDriver>(driver: &D, path: impl PathArg) -> IoResult<Vec<PathOwned>> {
  list_file_view(driver, path.as_path_view()).await
}

/// Names of the regular files directly inside `path`.
async fn list_file_view<D, T>(driver: &D, path: PathView<'_>) -> IoResult<Vec<T>>
where
  D: FsDriver,
  T: FileName,
{
  Ok(
    driver
      .fs_read_dir(path)
      .await?
      .into_iter()
      .filter(|entry| entry.is_file)
      .map(|entry| T::from_name(entry.name))
      .collect(),
  )
}
