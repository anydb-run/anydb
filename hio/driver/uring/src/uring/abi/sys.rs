//! `libc::syscall`, so no user-space ring library sits between this backend and
//! the kernel.

use std::{ffi::c_void, os::fd::RawFd};

use hio_posix::err::last_os_err;
use hio_trait::IoResult;
use libc::{SYS_io_uring_enter, SYS_io_uring_register, SYS_io_uring_setup, c_int, c_uint, syscall};

use super::*;

/// Creates a ring and returns its descriptor.
///
/// `param` is read and written by the kernel; the caller keeps it alive and
/// writable for the duration of the call.
pub(crate) fn sys_io_uring_setup(entry_cnt: u32, param: *mut IoUringParam) -> IoResult<RawFd> {
  // SAFETY: `param` points at a live, writable `IoUringParam`, and the kernel
  // only copies the fixed `IoUringParam` layout in and out.
  let res = unsafe { syscall(SYS_io_uring_setup, entry_cnt as c_uint, param) };
  if res < 0 {
    return Err(last_os_err());
  }
  Ok(res as RawFd)
}

/// Submits queued entries and optionally waits for completions.
///
/// `arg` and `arg_sz` describe the extended enter argument when
/// `IORING_ENTER_EXT_ARG` is present; otherwise both are zero. The kernel may
/// write through `arg`, as the opcode requires.
pub(crate) fn sys_io_uring_enter(
  fd: RawFd,
  to_submit: u32,
  wait_nr: u32,
  flag: u32,
  arg: *const c_void,
  arg_sz: usize,
) -> IoResult<usize> {
  // SAFETY: all scalar arguments are plain integers; `arg` is either null or
  // points at the argument structure named by `flag` and kept alive by the
  // caller, and the kernel reads or writes exactly that structure.
  let res = unsafe {
    syscall(
      SYS_io_uring_enter,
      fd as c_uint,
      to_submit as c_uint,
      wait_nr as c_uint,
      flag as c_uint,
      arg,
      arg_sz,
    )
  };
  if res < 0 {
    return Err(last_os_err());
  }
  Ok(res as usize)
}

/// Runs one register or unregister command on the ring.
///
/// `arg` points at the structure the opcode requires and is kept alive by the
/// caller; the kernel may write through it for commands that return a value.
pub(crate) fn sys_io_uring_register(
  fd: RawFd,
  op: u32,
  arg: *const c_void,
  nr_arg: u32,
) -> IoResult<i32> {
  // SAFETY: `arg` is either null or points at the structure selected by `op`,
  // which the caller keeps alive for the call, and the kernel honours `nr_arg`
  // as the number of elements there.
  let res = unsafe {
    syscall(
      SYS_io_uring_register,
      fd as c_uint,
      op as c_uint,
      arg,
      nr_arg as c_uint,
    )
  };
  if res < 0 {
    return Err(last_os_err());
  }
  Ok(res as c_int)
}
