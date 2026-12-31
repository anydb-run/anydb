#![cfg(all(target_os = "linux", feature = "fs"))]

//! Linux block-device geometry queries and hole-punch / discard primitives.
//!
//! Block devices expose byte capacity via `BLKGETSIZE64`, logical sector size
//! via `BLKSSZGET`, and range discard via `BLKDISCARD`; regular files punch
//! holes via `fallocate(FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE)`. These
//! primitives are synchronous system calls meant to run inside a disk worker
//! pool or behind explicit off-loop dispatch.

use std::os::fd::{FromRawFd, OwnedFd, RawFd};

use hio_posix::{
  err::{last_os_err, retry_eintr},
  fs::{MAX_OFF, stat_retry},
};
use hio_trait::{ErrorKind, IoError, IoResult};
use libc::{
  _SC_PAGESIZE, ENOSYS, ENOTTY, EOPNOTSUPP, F_DUPFD_CLOEXEC, FALLOC_FL_KEEP_SIZE,
  FALLOC_FL_PUNCH_HOLE, Ioctl, S_IFBLK, S_IFMT, S_IFREG, c_int, fallocate, fcntl, fstat, ioctl,
  off_t, stat, sysconf,
};

/// Linux `_IOR(0x12, 114, u64)` (`BLKGETSIZE64`).
const BLKGETSIZE64: Ioctl = 0x8008_1272_u32 as Ioctl;

/// Linux `_IO(0x12, 104)` (`BLKSSZGET`).
const BLKSSZGET: Ioctl = 0x1268 as Ioctl;

/// Linux `_IO(0x12, 119)` (`BLKDISCARD`).
const BLKDISCARD: Ioctl = 0x1277 as Ioctl;

/// Minimum fallback logical sector size for regular files.
const MIN_SECTOR_BYTE: u32 = 4096;

/// Reads raw `stat` metadata for `fd`, retrying signal interruptions.
pub fn fstat_raw(fd: RawFd) -> IoResult<stat> {
  if fd < 0 {
    return Err(IoError::new(ErrorKind::InvalidInput));
  }
  stat_retry(|slot| {
    // SAFETY: `fd` is a valid descriptor verified non-negative above, and
    // `slot` points to writable `stat` storage for the call duration.
    unsafe { fstat(fd, slot) }
  })
}

/// Returns the default sector/page size reported for regular files.
#[inline]
pub fn default_sector_byte() -> u32 {
  // SAFETY: `sysconf(_SC_PAGESIZE)` reads a process-wide kernel constant and
  // has no memory preconditions.
  let page = unsafe { sysconf(_SC_PAGESIZE) };
  u32::try_from(page)
    .unwrap_or(MIN_SECTOR_BYTE)
    .max(MIN_SECTOR_BYTE)
}

/// Queries usable capacity in bytes via `BLKGETSIZE64` on a block device `fd`.
pub fn block_size_byte_blk_fd(fd: RawFd) -> IoResult<u64> {
  if fd < 0 {
    return Err(IoError::new(ErrorKind::InvalidInput));
  }
  let mut size: u64 = 0;
  // SAFETY: `fd` is a live block-device descriptor and `size` is a writable `u64`.
  let rc = unsafe { ioctl(fd, BLKGETSIZE64, &raw mut size) };
  if rc < 0 {
    return Err(last_os_err());
  }
  Ok(size)
}

/// Queries usable capacity in bytes (`BLKGETSIZE64` on Linux block devices,
/// `st_size` on regular files).
pub fn block_size_byte_fd(fd: RawFd) -> IoResult<u64> {
  let st = fstat_raw(fd)?;
  if (st.st_mode & S_IFMT) == S_IFBLK {
    return block_size_byte_blk_fd(fd);
  }
  Ok(u64::try_from(st.st_size).unwrap_or(0))
}

/// Queries logical sector size in bytes via `BLKSSZGET` on a block device `fd`.
pub fn logical_sector_byte_blk_fd(fd: RawFd) -> IoResult<u32> {
  if fd < 0 {
    return Err(IoError::new(ErrorKind::InvalidInput));
  }
  let mut ssz: c_int = 0;
  // SAFETY: `fd` is a live block-device descriptor and `ssz` is a writable `c_int`.
  let rc = unsafe { ioctl(fd, BLKSSZGET, &raw mut ssz) };
  if rc < 0 {
    return Err(last_os_err());
  }
  let val = u32::try_from(ssz).map_err(|_| IoError::new(ErrorKind::InvalidData))?;
  if val == 0 || !val.is_power_of_two() {
    return Err(IoError::new(ErrorKind::InvalidData));
  }
  Ok(val)
}

/// Queries logical sector size in bytes (`BLKSSZGET` on Linux block devices,
/// page size / 4096 on regular files).
pub fn logical_sector_byte_fd(fd: RawFd) -> IoResult<u32> {
  let st = fstat_raw(fd)?;
  if (st.st_mode & S_IFMT) == S_IFBLK {
    return logical_sector_byte_blk_fd(fd);
  }
  Ok(default_sector_byte())
}

/// Discards `[offset, offset + len)` on block device `fd` via `BLKDISCARD`.
pub fn discard_block_fd(fd: RawFd, offset: u64, len: u64) -> IoResult<()> {
  if len == 0 {
    return Ok(());
  }
  if fd < 0 || offset.checked_add(len).is_none() {
    return Err(IoError::new(ErrorKind::InvalidInput));
  }
  let range: [u64; 2] = [offset, len];
  retry_eintr(|| {
    // SAFETY: `fd` is a live block-device descriptor and `range` holds two
    // initialized `u64` values alive across the syscall.
    unsafe { ioctl(fd, BLKDISCARD, range.as_ptr()) }
  })
  .map(|_| ())
  .map_err(|err| {
    if matches!(err.raw_os_error(), Some(EOPNOTSUPP | ENOTTY | ENOSYS)) {
      IoError::new(ErrorKind::Unsupported)
    } else {
      err
    }
  })
}

/// Punches a hole over `[offset, offset + len)` on regular file `fd`.
pub fn punch_hole_fd(fd: RawFd, offset: u64, len: u64) -> IoResult<()> {
  if len == 0 {
    return Ok(());
  }
  if fd < 0 || offset.checked_add(len).is_none_or(|end| end > MAX_OFF) {
    return Err(IoError::new(ErrorKind::InvalidInput));
  }
  retry_eintr(|| {
    // SAFETY: `fd` is a live regular file descriptor and `offset`/`len` were
    // checked to fit in signed `off_t`.
    unsafe {
      fallocate(
        fd,
        FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE,
        offset as off_t,
        len as off_t,
      )
    }
  })
  .map(|_| ())
  .map_err(|err| {
    if matches!(err.raw_os_error(), Some(EOPNOTSUPP | ENOSYS)) {
      IoError::new(ErrorKind::Unsupported)
    } else {
      err
    }
  })
}

/// Discards `[offset, offset + len)` via `BLKDISCARD` on block devices or
/// `fallocate(FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE)` on regular files.
pub fn discard_range_fd(fd: RawFd, offset: u64, len: u64) -> IoResult<()> {
  if len == 0 {
    return Ok(());
  }
  if fd < 0 || offset.checked_add(len).is_none() {
    return Err(IoError::new(ErrorKind::InvalidInput));
  }
  let st = fstat_raw(fd)?;
  match st.st_mode & S_IFMT {
    S_IFBLK => discard_block_fd(fd, offset, len),
    S_IFREG => punch_hole_fd(fd, offset, len),
    _ => Err(IoError::new(ErrorKind::Unsupported)),
  }
}

/// Duplicates `fd` with `FD_CLOEXEC` set so a worker thread can own it safely.
pub fn dup_cloexec(fd: RawFd) -> IoResult<OwnedFd> {
  if fd < 0 {
    return Err(IoError::new(ErrorKind::InvalidInput));
  }
  let dup = retry_eintr(|| {
    // SAFETY: `fd` is a live descriptor verified non-negative above, and
    // `F_DUPFD_CLOEXEC` takes a single `c_int` minimum fd bound.
    unsafe { fcntl(fd, F_DUPFD_CLOEXEC, 0) }
  })?;
  // SAFETY: `fcntl(F_DUPFD_CLOEXEC)` returned a fresh owned descriptor.
  Ok(unsafe { OwnedFd::from_raw_fd(dup) })
}
