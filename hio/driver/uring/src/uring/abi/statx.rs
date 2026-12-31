//! `libc::syscall`, so no user-space ring library sits between this backend and
//! the kernel.

use std::mem::offset_of;

use hio_trait::{assert_align, assert_size};

/// One timestamp of `struct statx`, in whole seconds plus nanoseconds.
#[cfg(feature = "fs")]
#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct StatxTimestamp {
  /// Whole seconds since the Unix epoch.
  pub tv_sec: i64,
  /// Nanoseconds below one second.
  pub tv_nsec: u32,
  /// Reserved.
  pub resv: i32,
}

#[cfg(feature = "fs")]
assert_size!(StatxTimestamp, 16);
#[cfg(feature = "fs")]
assert_align!(StatxTimestamp, 8);

/// Extended file attributes returned by the kernel, byte for byte from
/// `<linux/stat.h>`.
#[cfg(feature = "fs")]
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub(crate) struct Statx {
  /// Fields the kernel filled.
  pub stx_mask: u32,
  /// Preferred block size for I/O.
  pub stx_blksize: u32,
  /// Inode attribute bits.
  pub stx_attributes: u64,
  /// Hard link count.
  pub stx_nlink: u32,
  /// Owner user identifier.
  pub stx_uid: u32,
  /// Owner group identifier.
  pub stx_gid: u32,
  /// File type and permission bits.
  pub stx_mode: u16,
  /// Reserved.
  pub pad0: u16,
  /// Inode number.
  pub stx_ino: u64,
  /// File size in bytes.
  pub stx_size: u64,
  /// Allocated blocks, in 512-byte units.
  pub stx_blocks: u64,
  /// Which attribute bits the kernel supports.
  pub stx_attributes_mask: u64,
  /// Last access time.
  pub stx_atime: StatxTimestamp,
  /// Creation time, when the filesystem records one.
  pub stx_btime: StatxTimestamp,
  /// Last status change time.
  pub stx_ctime: StatxTimestamp,
  /// Last modification time.
  pub stx_mtime: StatxTimestamp,
  /// Device major number for a special file.
  pub stx_rdev_major: u32,
  /// Device minor number for a special file.
  pub stx_rdev_minor: u32,
  /// Device major number holding the file.
  pub stx_dev_major: u32,
  /// Device minor number holding the file.
  pub stx_dev_minor: u32,
  /// Mount identifier.
  pub stx_mnt_id: u64,
  /// Required alignment of a direct-I/O buffer.
  pub stx_dio_mem_align: u32,
  /// Required alignment of a direct-I/O file offset.
  pub stx_dio_offset_align: u32,
  /// Subvolume identifier.
  pub stx_subvol: u64,
  /// Smallest atomic write unit, in bytes.
  pub stx_atomic_write_unit_min: u32,
  /// Largest atomic write unit, in bytes.
  pub stx_atomic_write_unit_max: u32,
  /// Largest segment count of one atomic write.
  pub stx_atomic_write_segments_max: u32,
  /// Required alignment of a direct-I/O read offset.
  pub stx_dio_read_offset_align: u32,
  /// Optional atomic write unit ceiling.
  pub stx_atomic_write_unit_max_opt: u32,
  /// Reserved.
  pub pad1: u32,
  /// Reserved for future fields.
  pub spare: [u64; 8],
}

#[cfg(feature = "fs")]
assert_size!(Statx, 256);
#[cfg(feature = "fs")]
assert_align!(Statx, 8);
#[cfg(feature = "fs")]
const _: () = assert!(offset_of!(Statx, stx_mode) == 28);
#[cfg(feature = "fs")]
const _: () = assert!(offset_of!(Statx, stx_size) == 40);
#[cfg(feature = "fs")]
const _: () = assert!(offset_of!(Statx, stx_mtime) == 112);

#[cfg(feature = "fs")]
impl Statx {
  /// Creates an all-zero buffer for the kernel to fill.
  #[inline]
  pub(crate) const fn zeroed() -> Self {
    Self {
      stx_mask: 0,
      stx_blksize: 0,
      stx_attributes: 0,
      stx_nlink: 0,
      stx_uid: 0,
      stx_gid: 0,
      stx_mode: 0,
      pad0: 0,
      stx_ino: 0,
      stx_size: 0,
      stx_blocks: 0,
      stx_attributes_mask: 0,
      stx_atime: StatxTimestamp {
        tv_sec: 0,
        tv_nsec: 0,
        resv: 0,
      },
      stx_btime: StatxTimestamp {
        tv_sec: 0,
        tv_nsec: 0,
        resv: 0,
      },
      stx_ctime: StatxTimestamp {
        tv_sec: 0,
        tv_nsec: 0,
        resv: 0,
      },
      stx_mtime: StatxTimestamp {
        tv_sec: 0,
        tv_nsec: 0,
        resv: 0,
      },
      stx_rdev_major: 0,
      stx_rdev_minor: 0,
      stx_dev_major: 0,
      stx_dev_minor: 0,
      stx_mnt_id: 0,
      stx_dio_mem_align: 0,
      stx_dio_offset_align: 0,
      stx_subvol: 0,
      stx_atomic_write_unit_min: 0,
      stx_atomic_write_unit_max: 0,
      stx_atomic_write_segments_max: 0,
      stx_dio_read_offset_align: 0,
      stx_atomic_write_unit_max_opt: 0,
      pad1: 0,
      spare: [0; 8],
    }
  }
}

/// `STATX_*` mask bit: the file type is valid.
#[cfg(feature = "fs")]
pub(crate) const STATX_TYPE: u32 = 0x0001;
/// `STATX_*` mask bit: `stx_mode` permission bits are valid.
#[cfg(feature = "fs")]
pub(crate) const STATX_MODE: u32 = 0x0002;
/// `STATX_*` mask bit: `stx_nlink` is valid.
#[cfg(feature = "fs")]
pub(crate) const STATX_NLINK: u32 = 0x0004;
/// `STATX_*` mask bit: `stx_atime` is valid.
#[cfg(feature = "fs")]
pub(crate) const STATX_ATIME: u32 = 0x0020;
/// `STATX_*` mask bit: `stx_mtime` is valid.
#[cfg(feature = "fs")]
pub(crate) const STATX_MTIME: u32 = 0x0040;
/// `STATX_*` mask bit: `stx_ctime` is valid.
#[cfg(feature = "fs")]
pub(crate) const STATX_CTIME: u32 = 0x0080;
/// `STATX_*` mask bit: `stx_ino` is valid.
#[cfg(feature = "fs")]
pub(crate) const STATX_INO: u32 = 0x0100;
/// `STATX_*` mask bit: `stx_size` is valid.
#[cfg(feature = "fs")]
pub(crate) const STATX_SIZE: u32 = 0x0200;
/// `STATX_*` mask bit: `stx_btime` is valid.
#[cfg(feature = "fs")]
pub(crate) const STATX_BTIME: u32 = 0x0800;
/// Standard statx mask requesting type, mode, link, timestamps, inode and size.
#[cfg(feature = "fs")]
pub(crate) const STATX_BASIC_MASK: u32 = STATX_TYPE
  | STATX_MODE
  | STATX_NLINK
  | STATX_ATIME
  | STATX_MTIME
  | STATX_CTIME
  | STATX_INO
  | STATX_SIZE;
