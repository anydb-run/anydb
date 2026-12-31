//! Darwin block-device geometry queries and hole punching.
//!
//! These helpers stay behind `#[cfg(target_os = "macos")]` in a child module
//! so the shared POSIX file layer keeps a bounded size. Descriptor metadata
//! reads reuse the shared [`super::stat_retry`] loop.

use std::os::fd::RawFd;

use hio_trait::{ErrorKind, IoError, IoResult};
use libc::{ENOSYS, ENOTTY, EOPNOTSUPP, S_IFBLK, S_IFMT, S_IFREG, c_int, c_ulong, fcntl, ioctl};

use super::{MAX_OFF, stat_retry};
use crate::err::{last_os_err, retry_eintr};

/// `_IOR('d', 24, u32)`: logical block size of a Darwin block device.
const DKIOCGETBLOCKSIZE: c_ulong = 0x4004_6418;

/// `_IOR('d', 25, u64)`: block count of a Darwin block device.
const DKIOCGETBLOCKCOUNT: c_ulong = 0x4008_6419;

/// `fcntl` request that punches a hole over a byte range on Darwin.
const F_PUNCHHOLE: c_int = 99;

/// Lowest sector size reported for a host page size that is not a sector.
const MIN_SECTOR_BYTE: u32 = 4096;

/// Reads raw `stat` metadata for a live Darwin descriptor.
fn fstat_fd(fd: RawFd) -> IoResult<libc::stat> {
  if fd < 0 {
    return Err(IoError::new(ErrorKind::InvalidInput));
  }
  stat_retry(|slot| {
    // SAFETY: `fd` is verified non-negative and `slot` points to writable
    // `stat` storage for the duration of the call.
    unsafe { libc::fstat(fd, slot) }
  })
}

/// Queries the logical block size of a Darwin block device `fd`.
fn block_device_sector_byte(fd: RawFd) -> IoResult<u32> {
  let mut sector: u32 = 0;
  // SAFETY: `fd` is a live block-device descriptor and `sector` is writable
  // `u32` storage that the `DKIOCGETBLOCKSIZE` request fills.
  let rc = unsafe { ioctl(fd, DKIOCGETBLOCKSIZE, &raw mut sector) };
  if rc < 0 {
    return Err(last_os_err());
  }
  if sector == 0 || !sector.is_power_of_two() {
    return Err(IoError::new(ErrorKind::InvalidData));
  }
  Ok(sector)
}

/// Queries the byte capacity of a Darwin block device `fd`.
fn block_device_size_byte(fd: RawFd) -> IoResult<u64> {
  let mut block_cnt: u64 = 0;
  // SAFETY: `fd` is a live block-device descriptor and `block_cnt` is writable
  // `u64` storage that the `DKIOCGETBLOCKCOUNT` request fills.
  let rc = unsafe { ioctl(fd, DKIOCGETBLOCKCOUNT, &raw mut block_cnt) };
  if rc < 0 {
    return Err(last_os_err());
  }
  let sector = u64::from(block_device_sector_byte(fd)?);
  block_cnt
    .checked_mul(sector)
    .ok_or_else(|| IoError::new(ErrorKind::InvalidData))
}

/// Logical sector size reported for a regular file on Darwin.
fn default_sector_byte() -> u32 {
  // SAFETY: `sysconf` has no pointer arguments and only reports the host page
  // size for `_SC_PAGESIZE`.
  let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
  u32::try_from(page)
    .unwrap_or(MIN_SECTOR_BYTE)
    .max(MIN_SECTOR_BYTE)
}

/// Queries the byte capacity of a Darwin descriptor (`DKIOCGETBLOCKCOUNT` on a
/// block device, `st_size` on a regular file).
pub(super) fn block_size_byte_fd(fd: RawFd) -> IoResult<u64> {
  let st = fstat_fd(fd)?;
  if (st.st_mode & S_IFMT) == S_IFBLK {
    return block_device_size_byte(fd);
  }
  Ok(u64::try_from(st.st_size).unwrap_or(0))
}

/// Queries the logical sector size of a Darwin descriptor
/// (`DKIOCGETBLOCKSIZE` on a block device, host page size on a regular file).
pub(super) fn logical_sector_byte_fd(fd: RawFd) -> IoResult<u32> {
  let st = fstat_fd(fd)?;
  if (st.st_mode & S_IFMT) == S_IFBLK {
    return block_device_sector_byte(fd);
  }
  Ok(default_sector_byte())
}

/// Punches a hole over `[offset, offset + len)` of a regular file `fd`.
fn punch_hole_fd(fd: RawFd, offset: u64, len: u64) -> IoResult<()> {
  // `F_PUNCHHOLE` reads the kernel `struct fpunchhole`, which is two reserved
  // 32-bit words followed by the signed range bounds. Both bounds were
  // narrowed to the signed offset type by the caller, so three 64-bit words
  // carry the same layout and value bits.
  let mut hole: [u64; 3] = [0, offset, len];
  retry_eintr(|| {
    // SAFETY: `fd` is a live regular-file descriptor and `hole` names the
    // initialized words of one request the command only reads.
    unsafe { fcntl(fd, F_PUNCHHOLE, &raw mut hole) }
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

/// Discards or hole-punches `[offset, offset + len)` of a Darwin descriptor.
///
/// A regular file punches a hole while keeping its length; any other type has
/// no Darwin discard primitive and reports [`ErrorKind::Unsupported`].
pub(super) fn discard_range_fd(fd: RawFd, offset: u64, len: u64) -> IoResult<()> {
  let st = fstat_fd(fd)?;
  if (st.st_mode & S_IFMT) != S_IFREG {
    return Err(IoError::new(ErrorKind::Unsupported));
  }
  if offset.checked_add(len).is_none_or(|end| end > MAX_OFF) {
    return Err(IoError::new(ErrorKind::InvalidInput));
  }
  punch_hole_fd(fd, offset, len)
}
