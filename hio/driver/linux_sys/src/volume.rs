#![cfg(all(target_os = "linux", any(feature = "fs", feature = "watch")))]

//! Shared volume geometry and case-fold probing.
//!
//! Both the bulk directory scan and the mount snapshot describe mounted
//! filesystems the same way: block geometry from `statfs`, a magic-number gate
//! for the filesystems that fold case unconditionally, and an
//! `FS_IOC_GETFLAGS` probe only where `FS_CASEFOLD_FL` is defined.

#[cfg(feature = "watch")]
use std::ffi::CString;
use std::{
  ffi::CStr,
  mem::MaybeUninit,
  os::fd::{AsRawFd, FromRawFd, OwnedFd},
};

use hio_posix::err::retry_eintr;
#[cfg(feature = "watch")]
use hio_trait::{ErrorKind, IoError};
use hio_trait::{IoResult, VolumeInfo};
use libc::{
  EXT4_SUPER_MAGIC, F2FS_SUPER_MAGIC, FS_IOC_GETFLAGS, MSDOS_SUPER_MAGIC, O_CLOEXEC, O_DIRECTORY,
  O_NONBLOCK, O_RDONLY, c_long, ioctl, open, statfs,
};

/// `FS_CASEFOLD_FL`: inode lookups fold case.
const FS_CASEFOLD_FL: u32 = 0x4000_0000;

/// ExFAT mount magic.
const EXFAT_SUPER_MAGIC: u64 = 0x2011_BAB0;
/// CIFS mount magic.
const CIFS_MAGIC_NUMBER: u64 = 0xFF53_4D42;
/// SMB2 mount magic.
const SMB2_MAGIC_NUMBER: u64 = 0xFE53_4D42;
/// NTFS mount magic in little-endian byte order.
const NTFS_SB_MAGIC_LE: u64 = 0x5346_544E;
/// NTFS mount magic in big-endian byte order.
const NTFS_SB_MAGIC_BE: u64 = 0x7366_746E;

/// Widens one file-system counter whose sign and width differ across ABIs.
///
/// `f_bsize` is signed on glibc but unsigned on musl, and
/// `f_blocks`/`f_bavail` are `u32` on a 32-bit target. One generic conversion
/// keeps every target warning-free without per-architecture `cfg` blocks.
/// Magic numbers use [`MagicU64`] instead, since their bit pattern matters.
trait IntoU64 {
  /// Value as an unsigned count.
  fn into_u64(self) -> u64;
}

impl IntoU64 for u32 {
  #[inline]
  fn into_u64(self) -> u64 {
    u64::from(self)
  }
}

impl IntoU64 for i32 {
  #[inline]
  fn into_u64(self) -> u64 {
    self.max(0) as u64
  }
}

impl IntoU64 for u64 {
  #[inline]
  fn into_u64(self) -> u64 {
    self
  }
}

impl IntoU64 for i64 {
  #[inline]
  fn into_u64(self) -> u64 {
    self.max(0) as u64
  }
}

/// Widens a filesystem magic number while keeping its bit pattern.
///
/// A magic number is an opaque bit pattern, never a count, so a negative
/// signed value must zero-extend rather than sign-extend. This covers both
/// glibc's `c_long` (`i32` on 32-bit, `i64` on 64-bit) and musl's `c_uint`
/// (`u32`), where magics such as `F2FS_SUPER_MAGIC` have bit 31 set.
trait MagicU64 {
  /// Bit pattern of the magic as an unsigned 64-bit value.
  fn magic_u64(self) -> u64;
}

impl MagicU64 for u32 {
  #[inline]
  fn magic_u64(self) -> u64 {
    u64::from(self)
  }
}

impl MagicU64 for u64 {
  #[inline]
  fn magic_u64(self) -> u64 {
    self
  }
}

impl MagicU64 for i32 {
  #[inline]
  fn magic_u64(self) -> u64 {
    // Same-width reinterpretation keeps the low 32 bits intact.
    u64::from(self as u32)
  }
}

impl MagicU64 for i64 {
  #[inline]
  fn magic_u64(self) -> u64 {
    self as u64
  }
}

/// Reports whether `magic` denotes ext4 or f2fs, the only filesystems that
/// define `FS_CASEFOLD_FL`.
#[inline]
fn casefold_magic(magic: u64) -> bool {
  magic == EXT4_SUPER_MAGIC.magic_u64() || magic == F2FS_SUPER_MAGIC.magic_u64()
}

/// Reports whether the descriptor carries the case-fold attribute.
fn casefold_flag(cpath: &CStr) -> bool {
  let Ok(fd) = retry_eintr(|| {
    // SAFETY: `cpath` owns a NUL-terminated buffer alive for the call.
    // `O_NONBLOCK` keeps a hung network mount from stalling the probe, and
    // `O_DIRECTORY` rejects a path that stopped being a directory.
    unsafe {
      open(
        cpath.as_ptr(),
        O_RDONLY | O_NONBLOCK | O_DIRECTORY | O_CLOEXEC,
      )
    }
  }) else {
    // Opening is best effort: a volume that forbids it keeps the magic-based
    // answer instead of failing the whole query.
    return false;
  };
  // SAFETY: the successful call returned a fresh descriptor owned here.
  let fd = unsafe { OwnedFd::from_raw_fd(fd) };
  let mut flag: c_long = 0;
  // SAFETY: `fd` is a live descriptor and `flag` is one writable integer.
  let rc = unsafe { ioctl(fd.as_raw_fd(), FS_IOC_GETFLAGS, &raw mut flag) };
  rc == 0 && (flag as u32) & FS_CASEFOLD_FL != 0
}

/// Queries the space geometry and case sensitivity of the volume at `cpath`.
pub(crate) fn volume_info_of(cpath: &CStr) -> IoResult<VolumeInfo> {
  let mut st = MaybeUninit::<statfs>::uninit();
  retry_eintr(|| {
    // SAFETY: `cpath` is a NUL-terminated buffer alive for the call and `st`
    // points to writable `statfs` storage.
    unsafe { statfs(cpath.as_ptr(), st.as_mut_ptr()) }
  })?;
  // SAFETY: the successful call initialized `st`.
  let st = unsafe { st.assume_init() };
  let block_size = st.f_bsize.into_u64();
  let total_byte = st.f_blocks.into_u64().saturating_mul(block_size);
  let avail_byte = st.f_bavail.into_u64().saturating_mul(block_size);
  let magic = st.f_type.magic_u64();
  let magic_fold = matches!(
    magic,
    EXFAT_SUPER_MAGIC | CIFS_MAGIC_NUMBER | SMB2_MAGIC_NUMBER | NTFS_SB_MAGIC_LE | NTFS_SB_MAGIC_BE
  ) || magic == MSDOS_SUPER_MAGIC.magic_u64();
  // Only ext4 and f2fs define `FS_CASEFOLD_FL`. Probing any other mount would
  // open a path that may live on a hung network filesystem.
  let case_insensitive = magic_fold || (casefold_magic(magic) && casefold_flag(cpath));
  Ok(VolumeInfo {
    case_insensitive,
    block_size,
    total_byte,
    avail_byte,
  })
}

/// Queries `path` as a NUL-terminated byte string.
#[cfg(feature = "watch")]
pub(crate) fn volume_info_of_byte(path: &[u8]) -> IoResult<VolumeInfo> {
  let cpath = CString::new(path).map_err(|_| IoError::new(ErrorKind::InvalidInput))?;
  volume_info_of(&cpath)
}
