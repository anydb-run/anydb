//! Best-effort `FS_NOCOW_FL` hint applied to newly created empty files.
//!
//! On Linux the helper issues `FS_IOC_GETFLAGS` and `FS_IOC_SETFLAGS` through
//! `libc::ioctl`; filesystems that do not support the flag (`ENOTTY`,
//! `EOPNOTSUPP`, `EINVAL`) are treated as ignorable. Unexpected failures are
//! counted so callers can observe them. Other platforms expose the
//! same API as a no-op.

#[cfg(target_os = "linux")]
mod imp {
  use core::{cell::Cell, ffi::c_int, mem::size_of};
  use std::io::{Error as StdIoError, ErrorKind};

  use libc::{Ioctl, c_long, ioctl};

  // Linux `<linux/fs.h>` constants: `FS_NOCOW_FL` (0x0080_0000) and `FS_IOC_{GET,SET}FLAGS`.
  const FS_NOCOW_FL: c_long = 0x0080_0000;
  const FS_IOC_GETFLAGS: Ioctl =
    ((2_u64 << 30) | ((size_of::<c_long>() as u64) << 16) | ((b'f' as u64) << 8) | 1_u64) as Ioctl;
  const FS_IOC_SETFLAGS: Ioctl =
    ((1_u64 << 30) | ((size_of::<c_long>() as u64) << 16) | ((b'f' as u64) << 8) | 2_u64) as Ioctl;
  const ERRNO_ENOTTY: i32 = 25;

  thread_local! {
    static NON_IGNORABLE_IOC_ERR_CNT: Cell<u64> = const { Cell::new(0) };
  }

  #[inline]
  fn is_ignorable_ioctl_err(err: &StdIoError) -> bool {
    matches!(err.kind(), ErrorKind::Unsupported | ErrorKind::InvalidInput)
      || err.raw_os_error() == Some(ERRNO_ENOTTY)
  }

  #[inline]
  fn record_non_ignorable_err() {
    NON_IGNORABLE_IOC_ERR_CNT.with(|cnt| cnt.set(cnt.get().saturating_add(1)));
  }

  /// Returns the thread-local count of non-ignorable `FS_NOCOW_FL` ioctl failures observed.
  pub fn nocow_non_ignorable_err_count() -> u64 {
    NON_IGNORABLE_IOC_ERR_CNT.with(Cell::get)
  }

  /// Attempts `FS_NOCOW_FL` on a raw file descriptor, counting and surfacing non-ignorable errors.
  pub fn try_set_nocow_fd(fd: c_int) -> Result<(), StdIoError> {
    let mut flags: c_long = 0;
    // SAFETY: `fd` is supplied by an open `File` or an explicit fault probe, and
    // `&raw mut flags` points to a valid writable `c_long` for `FS_IOC_GETFLAGS`.
    let get_rc = unsafe { ioctl(fd, FS_IOC_GETFLAGS, &raw mut flags) };
    if get_rc < 0 {
      let err = StdIoError::last_os_error();
      if !is_ignorable_ioctl_err(&err) {
        record_non_ignorable_err();
        return Err(err);
      }
      return Ok(());
    }
    if (flags & FS_NOCOW_FL) != 0 {
      return Ok(());
    }
    flags |= FS_NOCOW_FL;
    // SAFETY: `fd` is a valid open descriptor and `&raw const flags` points to
    // an initialized `c_long` for `FS_IOC_SETFLAGS`.
    let set_rc = unsafe { ioctl(fd, FS_IOC_SETFLAGS, &raw const flags) };
    if set_rc < 0 {
      let err = StdIoError::last_os_error();
      if !is_ignorable_ioctl_err(&err) {
        record_non_ignorable_err();
        return Err(err);
      }
    }
    Ok(())
  }
}

#[cfg(not(target_os = "linux"))]
mod imp {
  use core::ffi::c_int;
  use std::io::Error as StdIoError;

  #[inline]
  pub fn nocow_non_ignorable_err_count() -> u64 {
    0
  }

  #[inline]
  pub fn try_set_nocow_fd(_fd: c_int) -> Result<(), StdIoError> {
    Ok(())
  }
}

pub use imp::{nocow_non_ignorable_err_count, try_set_nocow_fd};
