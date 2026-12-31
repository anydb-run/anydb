#![cfg(all(target_os = "windows", any(feature = "fs", feature = "watch")))]

//! Shared file/directory handle helpers.
//!
//! The file layers and the directory watch open the same kind of handle, so
//! the share mode, the `CreateFileW` wrapper, the volume block-size probe and
//! the POSIX mode bits they report live here exactly once.

use std::{
  io,
  os::windows::io::{FromRawHandle, OwnedHandle},
  ptr,
};

use hio_trait::{IoError, IoResult};
#[cfg(any(feature = "fs", feature = "watch"))]
use windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceW;
use windows_sys::Win32::{
  Foundation::INVALID_HANDLE_VALUE,
  Storage::FileSystem::{CreateFileW, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE},
};

/// Share mode every handle is opened with.
pub(crate) const SHARE_MODE: u32 = FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE;

/// POSIX mode of a directory.
#[cfg(feature = "fs")]
pub(crate) const MODE_DIR: u32 = 0o040755;

/// POSIX mode of a symbolic link.
#[cfg(feature = "fs")]
pub(crate) const MODE_SYMLINK: u32 = 0o120777;

/// POSIX mode of a writable regular file.
#[cfg(feature = "fs")]
pub(crate) const MODE_FILE: u32 = 0o100644;

/// POSIX mode of a read-only regular file.
#[cfg(feature = "fs")]
pub(crate) const MODE_FILE_READONLY: u32 = 0o100444;

/// Opens one path synchronously and wraps the result in an owned handle.
pub(crate) fn open_handle(
  wide: &[u16],
  access: u32,
  disposition: u32,
  file_attr: u32,
) -> IoResult<OwnedHandle> {
  // SAFETY: `wide` owns a NUL-terminated buffer alive for the call, both
  // optional pointers are null, and a success is a fresh handle owned here.
  let raw = unsafe {
    CreateFileW(
      wide.as_ptr(),
      access,
      SHARE_MODE,
      ptr::null(),
      disposition,
      file_attr,
      ptr::null_mut(),
    )
  };
  if raw == INVALID_HANDLE_VALUE {
    return Err(IoError::from(io::Error::last_os_error()));
  }
  // SAFETY: the fresh handle is owned by this value exclusively.
  Ok(unsafe { OwnedHandle::from_raw_handle(raw) })
}

/// Preferred transfer size of the volume mounted at `root`.
#[cfg(any(feature = "fs", feature = "watch"))]
pub(crate) fn block_size_byte(root: &[u16]) -> IoResult<u64> {
  let mut per_cluster = 0u32;
  let mut per_sector = 0u32;
  let mut free_cnt = 0u32;
  let mut total_cnt = 0u32;
  // SAFETY: `root` is NUL-terminated, and every out-parameter is one writable
  // `u32` for the duration of the call.
  if unsafe {
    GetDiskFreeSpaceW(
      root.as_ptr(),
      &raw mut per_cluster,
      &raw mut per_sector,
      &raw mut free_cnt,
      &raw mut total_cnt,
    )
  } == 0
  {
    return Err(IoError::from(io::Error::last_os_error()));
  }
  // Two `u32` factors always fit in the `u64` product.
  let block_byte = u64::from(per_sector) * u64::from(per_cluster);
  if block_byte == 0 {
    return Err(IoError::from(io::Error::new(
      io::ErrorKind::InvalidData,
      "the volume reported a zero block geometry",
    )));
  }
  Ok(block_byte)
}
