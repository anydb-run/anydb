//! Asynchronous file-system facade bound to the active platform driver.
//!
//! On a hosted target the free helpers enter the active [`crate::Runtime`] and
//! accept `impl AsRef<Path>`. A bare-metal build has no implicit runtime, so it
//! exposes the same type aliases and takes paths as [`hio_trait::PathView`];
//! its callers construct [`OpenOpt`] directly with `OpenOpt::new(driver)`.

#[cfg(not(target_os = "none"))]
use std::{ffi::OsString, path::Path};

#[cfg(all(feature = "ext", not(target_os = "none")))]
use hio_fs::ext as fs_ext;
#[cfg(all(feature = "ext", not(target_os = "none")))]
pub use hio_fs::ext::{birthtime_ns, from_raw, ino, try_lock_range, unlock_range};
#[cfg(not(target_os = "none"))]
pub use hio_fs::{
  ActiveDriver, ActiveFile, ActiveFuture, ActiveOpenOpt, bind_active_driver, swap_active_driver,
  try_active_concrete_driver, try_active_driver,
};
pub use hio_fs::{
  AtomicSyncMode, AtomicWrite, ContentDigest, DEFAULT_MAX_INFLIGHT_COST, FileFingerprint,
  FileReloader, FixedBuf, FixedBufPool, FlushMode, FsError, IoClass, IoClassCfg, IoOpKind,
  IoPermit, IoPermitFut, IoSched, MAX_FIXED_BUF_SLOT, MAX_IO_CLASS, PathArg, ReloadErr,
  ReloadOutcome, Result, SpillFile, SpillRange, WAL_TEAR_SECTOR_BYTE, is_eof_header_sector_tear,
  is_eof_sector_tear, send_file, send_file_exact, send_file_fallback, write_atomic_stream_with,
  write_atomic_with,
};
#[cfg(unix)]
pub use hio_fs::{block_size_byte_fd, discard_range_fd, logical_sector_byte_fd};
#[cfg(not(target_os = "none"))]
pub use hio_fs::{nocow_non_ignorable_err_count, try_set_nocow_fd};
#[cfg(not(target_os = "none"))]
use hio_trait::IoBuf;
#[cfg(not(target_os = "none"))]
use hio_trait::IoDriver;
#[cfg(not(target_os = "none"))]
use hio_trait::IoResult;
#[cfg(all(feature = "ext", not(target_os = "none")))]
use hio_trait::PathOwned;
#[cfg(not(target_os = "none"))]
pub use hio_trait::VolumeInfo;
pub use hio_trait::{
  Advise, AsDriverFile, DEFAULT_IO_SHARE, DirEntry, FileStat, FsDriver, FsExtDriver, IoSliceRaw,
  SyncMode,
};

use crate::rt::PlatDriver;
#[cfg(not(target_os = "none"))]
use crate::rt::current_driver;

/// Platform-specialized open file handle.
pub type File = hio_fs::File<PlatDriver>;

/// Platform-specialized 4 KB sector-aligned buffered writer.
pub type DirectBufWriter = hio_fs::DirectBufWriter<PlatDriver>;

/// Whether the active platform driver pins registered fixed buffers.
///
/// A caller asks this before allocating an arena it intends to register.
/// The readiness backend and every non-Linux host report `false`, so the
/// caller keeps using ordinary buffers instead of probing a failed
/// registration. Must be called on a runtime thread; use
/// [`crate::try_current_driver`] first when the context is not known.
#[cfg(not(target_os = "none"))]
#[inline]
pub fn fixed_buf() -> bool {
  FsExtDriver::fixed_buf(&*current_driver())
}

/// Registers `buf_li` as the active driver's fixed buffers.
///
/// The table is registered once: a second call fails instead of appending, so
/// a caller that owns several arenas registers them in one list or keeps the
/// extras on the ordinary path. Must be called on a runtime thread.
///
/// # Safety
///
/// Every buffer in `buf_li` must stay valid, and neither be freed nor
/// reallocated, until [`unregister_buf_li`] returns or the driver is dropped.
#[cfg(not(target_os = "none"))]
pub unsafe fn register_buf_li(buf_li: &[IoSliceRaw]) -> IoResult<()> {
  // SAFETY: forwarded from this function's contract.
  unsafe { FsExtDriver::register_buf_li(&*current_driver(), buf_li) }
}

/// Drops the active driver's fixed-buffer registration.
///
/// Must be called on a runtime thread.
///
/// # Safety
///
/// No transfer may still reference a registered buffer. Wait for every
/// cancelled fixed transfer to be reaped before calling this.
#[cfg(not(target_os = "none"))]
pub unsafe fn unregister_buf_li() -> IoResult<()> {
  // SAFETY: forwarded from this function's contract.
  unsafe { FsExtDriver::unregister_buf_li(&*current_driver()) }
}

/// Platform-specialized pooled buffered reader.
pub type FileBufReader = hio_fs::FileBufReader<PlatDriver>;

/// Platform-specialized pooled buffered writer.
pub type FileBufWriter = hio_fs::FileBufWriter<PlatDriver>;

/// Chainable open options bound to the active platform driver.
pub type OpenOpt = hio_fs::OpenOpt<PlatDriver>;

/// Creates open options bound to the current thread's [`crate::Runtime`].
///
/// A bare-metal build has no implicit runtime: callers there use
/// [`OpenOpt::new`] with an explicit driver instead.
#[cfg(not(target_os = "none"))]
#[inline]
pub fn open_opt() -> OpenOpt {
  OpenOpt::new(current_driver())
}

/// Claims a Linux block device with Direct I/O and no creation or truncation.
///
/// This synchronous provisioning operation checks the device number before
/// and after opening. Closing the returned handle releases the claim.
#[cfg(target_os = "linux")]
pub fn open_block_exclusive(path: &Path, expected_dev: u64) -> IoResult<File> {
  let driver = current_driver();
  let raw = driver.open_block_exclusive(path, expected_dev)?;
  Ok(File::from_raw(driver, raw))
}

/// Generates a free helper forwarding one `path` to the active driver.
///
/// The host-only helpers below differ only in the `hio_fs` function they call,
/// so one macro keeps every signature and doc comment visible at the call site.
macro_rules! path_fn {
  ($(#[$doc:meta])* $name:ident -> $ret:ty, $call:path) => {
    $(#[$doc])*
    #[cfg(not(target_os = "none"))]
    #[inline]
    pub async fn $name(path: impl AsRef<Path>) -> IoResult<$ret> {
      $call(&*current_driver(), path).await
    }
  };
}

/// Reports whether the active driver supports Direct I/O.
#[cfg(not(target_os = "none"))]
#[inline]
pub fn direct_io() -> bool {
  current_driver().cap().direct_io
}

/// Opens `path` for reading on the current runtime's driver.
#[cfg(not(target_os = "none"))]
#[inline]
pub async fn open(path: impl AsRef<Path>) -> IoResult<File> {
  File::open(current_driver(), path).await
}

/// Creates and truncates `path` for writing on the current runtime's driver.
#[cfg(not(target_os = "none"))]
#[inline]
pub async fn create(path: impl AsRef<Path>) -> IoResult<File> {
  File::create(current_driver(), path).await
}

/// Reads the entire contents of `path` on the current runtime's driver.
#[cfg(not(target_os = "none"))]
#[inline]
pub async fn read(path: impl AsRef<Path>) -> IoResult<Vec<u8>> {
  hio_fs::read(&current_driver(), path).await
}

/// Reads the entire contents of `path`, yielding once per 64 KiB chunk.
#[cfg(not(target_os = "none"))]
#[inline]
pub async fn read_to_end_yielding(path: impl AsRef<Path>) -> IoResult<Vec<u8>> {
  hio_fs::read_to_end_yielding(&current_driver(), path).await
}

/// Replaces `path` with `data` on the current runtime's driver.
#[cfg(not(target_os = "none"))]
#[inline]
pub async fn write(path: impl AsRef<Path>, data: &[u8]) -> IoResult<()> {
  hio_fs::write(&current_driver(), path, data).await
}

/// Replaces `path` with owned buffer `data` on the current runtime's driver without copying.
#[cfg(not(target_os = "none"))]
#[inline]
pub async fn write_owned<B: IoBuf>(path: impl AsRef<Path>, data: B) -> IoResult<()> {
  hio_fs::write_owned(&current_driver(), path, data).await
}

/// Replaces `path` with `data` through a flushed sibling temporary file.
#[cfg(not(target_os = "none"))]
#[inline]
pub async fn write_atomic(path: impl AsRef<Path>, data: &[u8]) -> IoResult<()> {
  hio_fs::write_atomic(&current_driver(), path, data).await
}

/// Replaces `path` with owned buffer `data` atomically without copying.
#[cfg(not(target_os = "none"))]
#[inline]
pub async fn write_atomic_owned<B: IoBuf>(path: impl AsRef<Path>, data: B) -> IoResult<()> {
  hio_fs::write_atomic_owned(&current_driver(), path, data).await
}

/// Updates access and modification timestamps of `path` on the current runtime's driver.
#[cfg(all(feature = "ext", not(target_os = "none")))]
#[inline]
pub async fn set_time(
  path: impl AsRef<Path>,
  atime_ns: Option<i64>,
  mtime_ns: Option<i64>,
) -> IoResult<()> {
  fs_ext::set_time(&*current_driver(), path, atime_ns, mtime_ns).await
}

/// Reads the target of the symbolic link at `path`.
#[cfg(all(feature = "ext", not(target_os = "none")))]
#[inline]
pub async fn read_link(path: impl AsRef<Path>) -> IoResult<PathOwned> {
  fs_ext::read_link(&*current_driver(), path).await
}

/// Creates a symbolic link at `dst` pointing to `src`.
#[cfg(all(feature = "ext", not(target_os = "none")))]
#[inline]
pub async fn symlink(src: impl AsRef<Path>, dst: impl AsRef<Path>) -> IoResult<()> {
  fs_ext::symlink(&*current_driver(), src, dst).await
}

/// Creates a hard link at `dst` referring to the existing file `src`.
#[cfg(all(feature = "ext", not(target_os = "none")))]
#[inline]
pub async fn hard_link(src: impl AsRef<Path>, dst: impl AsRef<Path>) -> IoResult<()> {
  fs_ext::hard_link(&*current_driver(), src, dst).await
}

/// Queries capacity and filesystem capabilities of the volume holding `path`.
#[cfg(not(target_os = "none"))]
#[inline]
pub async fn volume_info(path: impl AsRef<Path>) -> IoResult<VolumeInfo> {
  hio_fs::volume_info(&*current_driver(), path).await
}
path_fn!(
  /// Metadata of `path`.
  metadata -> FileStat, hio_fs::metadata
);
path_fn!(
  /// Creates a single directory.
  create_dir -> (), hio_fs::create_dir
);
path_fn!(
  /// Creates a directory and any missing parent directories.
  create_dir_all -> (), hio_fs::create_dir_all
);
path_fn!(
  /// Removes one file.
  remove_file -> (), hio_fs::remove_file
);
path_fn!(
  /// Removes one empty directory.
  remove_dir -> (), hio_fs::remove_dir
);

/// Removes `path` when it exists, treating a missing file as success.
#[cfg(not(target_os = "none"))]
#[inline]
pub async fn remove_file_if_exists(path: impl AsRef<Path>) -> IoResult<()> {
  hio_fs::remove_file_if_exists(&*current_driver(), path).await
}
path_fn!(
  /// Flushes a directory entry so creations and renames survive crashes.
  sync_dir -> (), hio_fs::sync_dir
);
path_fn!(
  /// Lists directory entries in `path`.
  read_dir -> Vec<DirEntry>, hio_fs::read_dir
);
path_fn!(
  /// Names of regular files directly inside `path`.
  list_file_li -> Vec<OsString>, hio_fs::list_file_li
);

/// Renames `src` to `dst`, replacing an existing target.
#[cfg(not(target_os = "none"))]
#[inline]
pub async fn rename(src: impl AsRef<Path>, dst: impl AsRef<Path>) -> IoResult<()> {
  hio_fs::rename(&*current_driver(), src, dst).await
}
