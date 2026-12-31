//! Extended file operations over [`FsExtDriver`].
//!
//! The base file layer covers open, positional read/write, durability and
//! metadata. This module adds the pieces a storage engine reaches for next:
//! birth time and inode identity, advisory byte-range locks, scatter-gather
//! positional transfers, symbolic and hard links, timestamp updates and raw
//! handle adoption.
//!
//! Every function only names the driver, the open handle or the path, so a
//! caller that needs a single extended operation does not reach into a backend.

use std::{path::Path, rc::Rc};

use hio_trait::{AsDriverFile, FsDriver, FsExtDriver, IntoPathView, IoResult, PathOwned};

use crate::File;

/// Creation (birth) time of `file` in nanoseconds since the Unix epoch.
///
/// Only the base metadata call is needed, so the bound stays [`FsDriver`].
pub async fn birthtime_ns<D: FsDriver>(file: &File<D>) -> IoResult<Option<i64>> {
  Ok(file.stat().await?.birthtime_ns)
}

/// Stable inode or volume object identifier of `file`.
///
/// Only the base metadata call is needed, so the bound stays [`FsDriver`].
pub async fn ino<D: FsDriver>(file: &File<D>) -> IoResult<u64> {
  Ok(file.stat().await?.ino)
}

/// Attempts a non-blocking advisory lock on `[off, off + len)` of `file`.
///
/// Returns `Ok(false)` when another holder already owns the range.
pub async fn try_lock_range<D: FsExtDriver>(
  file: &File<D>,
  off: u64,
  len: u64,
  exclusive: bool,
) -> IoResult<bool> {
  file
    .driver()
    .file_try_lock_range(AsDriverFile::driver_file(file), off, len, exclusive)
    .await
}

/// Releases a previously held advisory lock on `[off, off + len)` of `file`.
pub async fn unlock_range<D: FsExtDriver>(file: &File<D>, off: u64, len: u64) -> IoResult<()> {
  file
    .driver()
    .file_unlock_range(AsDriverFile::driver_file(file), off, len)
    .await
}

/// Reads the target of the symbolic link at `path`.
pub async fn read_link<D: FsExtDriver>(driver: &D, path: impl AsRef<Path>) -> IoResult<PathOwned> {
  driver.fs_read_link(path.as_ref().into_path_view()).await
}

/// Creates a symbolic link at `dst` pointing to `src`.
pub async fn symlink<D: FsExtDriver>(
  driver: &D,
  src: impl AsRef<Path>,
  dst: impl AsRef<Path>,
) -> IoResult<()> {
  driver
    .fs_symlink(src.as_ref().into_path_view(), dst.as_ref().into_path_view())
    .await
}

/// Creates a hard link at `dst` referring to the existing file `src`.
pub async fn hard_link<D: FsExtDriver>(
  driver: &D,
  src: impl AsRef<Path>,
  dst: impl AsRef<Path>,
) -> IoResult<()> {
  driver
    .fs_hard_link(src.as_ref().into_path_view(), dst.as_ref().into_path_view())
    .await
}

/// Sets access and modification timestamps of `path` without following a
/// trailing symbolic link.
pub async fn set_time<D: FsExtDriver>(
  driver: &D,
  path: impl AsRef<Path>,
  atime_ns: Option<i64>,
  mtime_ns: Option<i64>,
) -> IoResult<()> {
  driver
    .fs_set_time(path.as_ref().into_path_view(), atime_ns, mtime_ns)
    .await
}

/// Adopts a pre-opened native handle and wraps it as a [`File`].
///
/// # Safety
///
/// `raw` must be an open handle whose exclusive ownership moves into the
/// driver. Invalid handles must be rejected without closing unrelated ones.
pub unsafe fn from_raw<D: FsExtDriver>(driver: Rc<D>, raw: D::RawHandle) -> IoResult<File<D>> {
  // SAFETY: ownership of `raw` transfers to this call, as the function contract
  // requires.
  let handle = unsafe { driver.file_from_raw(raw) }?;
  Ok(File::from_raw(driver, handle))
}
