//! Socket option inspection.

use std::{ffi::c_void, mem::size_of, os::fd::RawFd};

/// Reads one integer socket option.
pub fn get_opt_int(fd: RawFd, level: libc::c_int, opt: libc::c_int) -> libc::c_int {
  let mut val: libc::c_int = 0;
  let mut len = size_of::<libc::c_int>() as libc::socklen_t;
  // SAFETY: `val` and `len` are live locals, and the kernel writes one `c_int`
  // through the pointer without exceeding the storage size.
  let res = unsafe {
    libc::getsockopt(
      fd,
      level,
      opt,
      (&raw mut val).cast::<c_void>(),
      &raw mut len,
    )
  };
  assert_eq!(res, 0, "getsockopt {level}/{opt} failed");
  val
}
