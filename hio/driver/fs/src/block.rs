//! Block-device geometry queries and hole-punch / discard primitives.
//!
//! On Linux the descriptor primitives delegate directly to
//! [`hio_linux_sys::block`], which owns the `BLKGETSIZE64`, `BLKSSZGET` and
//! `BLKDISCARD` ioctls as well as `fallocate(FALLOC_FL_PUNCH_HOLE |
//! FALLOC_FL_KEEP_SIZE)`. On macOS the same primitives delegate to
//! `hio_posix::fs`, which reuses the shared `stat_retry` loop. Unsupported
//! platforms return [`ErrorKind::Unsupported`] explicitly instead of silently
//! succeeding. These descriptor helpers are synchronous primitives for callers
//! already running on a blocking worker; asynchronous [`crate::File`] methods
//! dispatch through [`hio_trait::FsDriver`] instead.

#[cfg(unix)]
use std::os::fd::RawFd;

#[cfg(all(unix, not(any(target_os = "linux", target_os = "macos"))))]
use hio_buf::io_align;
#[cfg(target_os = "linux")]
use hio_linux_sys::block as linux_block;
#[cfg(target_os = "macos")]
use hio_posix::fs;
#[cfg(all(unix, not(any(target_os = "linux", target_os = "macos"))))]
use hio_posix::fs::stat_retry;
#[cfg(unix)]
use hio_trait::{ErrorKind, IoError, IoResult};
#[cfg(all(unix, not(any(target_os = "linux", target_os = "macos"))))]
use libc::{fstat, stat};

/// Queries the byte capacity of an open descriptor (`BLKGETSIZE64` on Linux
/// block devices, `DKIOCGETBLOCKCOUNT` on macOS block devices, `fstat.st_size`
/// on regular files).
#[cfg(unix)]
pub fn block_size_byte_fd(fd: RawFd) -> IoResult<u64> {
  #[cfg(target_os = "linux")]
  {
    linux_block::block_size_byte_fd(fd)
  }
  #[cfg(target_os = "macos")]
  {
    fs::block_size_byte_fd(fd)
  }
  #[cfg(not(any(target_os = "linux", target_os = "macos")))]
  {
    let st = fstat_fd(fd)?;
    Ok(u64::try_from(st.st_size).unwrap_or(0))
  }
}

/// Queries the logical sector size in bytes (`BLKSSZGET` on Linux block
/// devices, `DKIOCGETBLOCKSIZE` on macOS block devices, `io_align()` on regular
/// files and other Unix targets).
#[cfg(unix)]
pub fn logical_sector_byte_fd(fd: RawFd) -> IoResult<u32> {
  #[cfg(target_os = "linux")]
  {
    linux_block::logical_sector_byte_fd(fd)
  }
  #[cfg(target_os = "macos")]
  {
    fs::logical_sector_byte_fd(fd)
  }
  #[cfg(not(any(target_os = "linux", target_os = "macos")))]
  {
    let _st = fstat_fd(fd)?;
    Ok(io_align() as u32)
  }
}

/// Discards or hole-punches `[offset, offset + len)` on an open descriptor.
///
/// On Linux block devices, issues `BLKDISCARD`; on Linux regular files, issues
/// `fallocate(FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE)`. On macOS the call
/// delegates to `hio_posix::fs::discard_range_fd`, which punches regular files
/// with `F_PUNCHHOLE` and reports [`ErrorKind::Unsupported`] for other file
/// types. On other unsupported platforms returns [`ErrorKind::Unsupported`]
/// without masking the missing capability.
#[cfg(unix)]
pub fn discard_range_fd(fd: RawFd, offset: u64, len: u64) -> IoResult<()> {
  if len == 0 {
    return Ok(());
  }
  if offset.checked_add(len).is_none() {
    return Err(IoError::new(ErrorKind::InvalidInput));
  }
  #[cfg(target_os = "linux")]
  {
    linux_block::discard_range_fd(fd, offset, len)
  }
  #[cfg(target_os = "macos")]
  {
    fs::discard_range_fd(fd, offset, len)
  }
  #[cfg(not(any(target_os = "linux", target_os = "macos")))]
  {
    let _st = fstat_fd(fd)?;
    Err(IoError::new(ErrorKind::Unsupported))
  }
}

#[cfg(all(unix, not(any(target_os = "linux", target_os = "macos"))))]
fn fstat_fd(fd: RawFd) -> IoResult<stat> {
  stat_retry(|slot| {
    // SAFETY: `fd` is provided by a live `File` handle and `slot` is writable
    // `stat` storage for the duration of the call.
    unsafe { fstat(fd, slot) }
  })
}
