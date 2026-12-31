//! Filesystem submission-entry constructors.

#[cfg(any(feature = "net", feature = "fs"))]
use std::os::fd::RawFd;

use crate::uring::abi::*;

impl Sqe {
  /// Prepares a positional read into registered buffer slot `buf_index`.
  #[cfg(feature = "fs")]
  #[inline]
  pub(crate) fn prep_read_fixed(
    fd: RawFd,
    buf: *mut u8,
    len: u32,
    off: u64,
    buf_index: u16,
    user_data: u64,
  ) -> Self {
    Self {
      opcode: op_code::OP_READ_FIXED,
      fd,
      addr: buf.addr() as u64,
      len,
      off,
      buf_index,
      user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares a positional write from registered buffer slot `buf_index`.
  #[cfg(feature = "fs")]
  #[inline]
  pub(crate) fn prep_write_fixed(
    fd: RawFd,
    buf: *const u8,
    len: u32,
    off: u64,
    buf_index: u16,
    user_data: u64,
  ) -> Self {
    Self {
      opcode: op_code::OP_WRITE_FIXED,
      fd,
      addr: buf.addr() as u64,
      len,
      off,
      buf_index,
      user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares an open of `path` relative to `dfd`.
  #[cfg(feature = "fs")]
  #[inline]
  pub(crate) fn prep_openat(
    dfd: RawFd,
    path: *const libc::c_char,
    flag: i32,
    mode: libc::mode_t,
    user_data: u64,
  ) -> Self {
    Self {
      opcode: op_code::OP_OPENAT,
      fd: dfd,
      addr: path.addr() as u64,
      len: mode,
      off: 0,
      op_flag: flag as u32,
      user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares a read of `len` bytes into `buf` at file offset `off`.
  #[cfg(feature = "fs")]
  #[inline]
  pub(crate) fn prep_read(fd: RawFd, buf: *mut u8, len: u32, off: u64, user_data: u64) -> Self {
    Self {
      opcode: op_code::OP_READ,
      fd,
      addr: buf.addr() as u64,
      len,
      off,
      user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares a write of `len` bytes from `buf` at file offset `off`.
  #[cfg(feature = "fs")]
  #[inline]
  pub(crate) fn prep_write(fd: RawFd, buf: *const u8, len: u32, off: u64, user_data: u64) -> Self {
    Self {
      opcode: op_code::OP_WRITE,
      fd,
      addr: buf.addr() as u64,
      len,
      off,
      user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares a flush of `fd` with `IORING_FSYNC_*` flags.
  #[cfg(feature = "fs")]
  #[inline]
  pub(crate) const fn prep_fsync(fd: RawFd, fsync_flag: u32, user_data: u64) -> Self {
    Self {
      opcode: op_code::OP_FSYNC,
      fd,
      op_flag: fsync_flag,
      user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares a truncation of `fd` to `len` bytes.
  #[cfg(feature = "fs")]
  #[inline]
  pub(crate) const fn prep_ftruncate(fd: RawFd, len: u64, user_data: u64) -> Self {
    Self {
      opcode: op_code::OP_FTRUNCATE,
      fd,
      off: len,
      user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares a preallocation of `[off, off + len)` in `fd` with `mode`.
  #[cfg(feature = "fs")]
  #[inline]
  pub(crate) const fn prep_fallocate(
    fd: RawFd,
    mode: i32,
    off: u64,
    len: u64,
    user_data: u64,
  ) -> Self {
    Self {
      opcode: op_code::OP_FALLOCATE,
      fd,
      addr: len,
      len: mode as u32,
      off,
      user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares an advice of `advice` for the `len` bytes at `off` in `fd`.
  #[cfg(feature = "fs")]
  #[inline]
  pub(crate) const fn prep_fadvise(
    fd: RawFd,
    off: u64,
    len: u32,
    advice: i32,
    user_data: u64,
  ) -> Self {
    Self {
      opcode: op_code::OP_FADVISE,
      fd,
      len,
      off,
      op_flag: advice as u32,
      user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares a statx of `path` relative to `dfd` into `statx`.
  ///
  /// The kernel writes the attributes through `statx`, which must stay valid
  /// until the request completes.
  #[cfg(feature = "fs")]
  #[inline]
  pub(crate) fn prep_statx(
    dfd: RawFd,
    path: *const libc::c_char,
    flag: i32,
    mask: u32,
    statx: *mut Statx,
    user_data: u64,
  ) -> Self {
    Self {
      opcode: op_code::OP_STATX,
      fd: dfd,
      addr: path.addr() as u64,
      len: mask,
      off: statx.addr() as u64,
      op_flag: flag as u32,
      user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares a creation of directory `path` relative to `dfd`.
  #[cfg(feature = "fs")]
  #[inline]
  pub(crate) fn prep_mkdirat(
    dfd: RawFd,
    path: *const libc::c_char,
    mode: libc::mode_t,
    user_data: u64,
  ) -> Self {
    Self {
      opcode: op_code::OP_MKDIRAT,
      fd: dfd,
      addr: path.addr() as u64,
      len: mode,
      off: 0,
      user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares a removal of `path` relative to `dfd` with `flag`.
  #[cfg(feature = "fs")]
  #[inline]
  pub(crate) fn prep_unlinkat(
    dfd: RawFd,
    path: *const libc::c_char,
    flag: i32,
    user_data: u64,
  ) -> Self {
    Self {
      opcode: op_code::OP_UNLINKAT,
      fd: dfd,
      addr: path.addr() as u64,
      op_flag: flag as u32,
      user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares a rename of `old_path` to `new_path` with `flag`.
  #[cfg(feature = "fs")]
  #[inline]
  pub(crate) fn prep_renameat(
    old_dfd: RawFd,
    old_path: *const libc::c_char,
    new_dfd: RawFd,
    new_path: *const libc::c_char,
    flag: u32,
    user_data: u64,
  ) -> Self {
    Self {
      opcode: op_code::OP_RENAMEAT,
      fd: old_dfd,
      addr: old_path.addr() as u64,
      len: new_dfd as u32,
      off: new_path.addr() as u64,
      op_flag: flag,
      user_data,
      ..Self::zeroed()
    }
  }
}
